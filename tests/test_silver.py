"""Tests for Silver deduplication, schema enforcement, standardization, and quarantine routing."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession

from src.config import PipelineConfig
from src.pipeline.bronze import run_bronze
from src.pipeline.silver import run_silver
from src.pipeline.spark_session import read_table


def _write_raw_batch(
    base_dir: Path,
    batch_date: str,
    customers_csv: str,
    products_csv: str,
    orders_rows: list[dict],
) -> None:
    batch_dir = base_dir / "raw" / batch_date
    batch_dir.mkdir(parents=True, exist_ok=True)
    (batch_dir / "customers.csv").write_text(customers_csv, encoding="utf-8")
    (batch_dir / "products.csv").write_text(products_csv, encoding="utf-8")
    (batch_dir / "orders.jsonl").write_text(
        "\n".join(json.dumps(r) for r in orders_rows) + "\n",
        encoding="utf-8",
    )


def test_silver_deduplication_keeps_latest_record_by_timestamp(
    spark: SparkSession,
    pipeline_config: PipelineConfig,
) -> None:
    _write_raw_batch(
        pipeline_config.local_data_dir,
        "2026-12-01",
        customers_csv=(
            "customer_id,full_name,email,country,segment,updated_at\n"
            "CUST-1,  alice smith ,ALICE@EXAMPLE.COM, usa ,vip,2026-12-01T08:00:00Z\n"
        ),
        products_csv=(
            "product_id,product_name,category,unit_price,currency,updated_at\n"
            "PROD-1,Laptop,electronics,$1200.00,usd,2026-12-01T08:00:00Z\n"
        ),
        orders_rows=[
            {
                "order_id": "ORD-DUP-1",
                "customer_id": "CUST-1",
                "product_id": "PROD-1",
                "quantity": 1,
                "unit_price": "1200.00",
                "currency": "usd",
                "order_status": "PENDING",
                "payment_method": "card",
                "order_timestamp": "2026-12-01T09:00:00Z",
                "extra_drift_col": "v1",
            },
            {
                "order_id": "ORD-DUP-1",
                "customer_id": "CUST-1",
                "product_id": "PROD-1",
                "quantity": 2,
                "unit_price": "$1200.00",
                "currency": "USD",
                "order_status": "COMPLETED",
                "payment_method": "card",
                "order_timestamp": "2026-12-01T14:30:00Z",
                "extra_drift_col": "v2",
            },
        ],
    )

    run_bronze(spark, pipeline_config, "2026-12-01")
    metrics = run_silver(spark, pipeline_config, "2026-12-01")

    assert metrics["orders"].silver_rows == 1
    assert metrics["orders"].dedup_dropped_rows == 1
    assert metrics["orders"].quarantine_rows == 0

    silver_orders = read_table(spark, pipeline_config.silver_path("orders"))
    assert "extra_drift_col" not in silver_orders.columns
    row = silver_orders.first()
    assert row["order_status"] == "completed"
    assert row["quantity"] == 2
    assert float(row["total_amount"]) == 2400.00

    silver_cust = read_table(spark, pipeline_config.silver_path("customers")).first()
    assert silver_cust["country"] == "US"
    assert silver_cust["segment"] == "VIP"
    assert silver_cust["email"] == "alice@example.com"


def test_silver_routes_all_invalid_records_to_quarantine_with_error_reason(
    spark: SparkSession,
    pipeline_config: PipelineConfig,
) -> None:
    _write_raw_batch(
        pipeline_config.local_data_dir,
        "2026-12-01",
        customers_csv=(
            "customer_id,full_name,email,country,segment,updated_at\n"
            "CUST-1,Valid User,valid@example.com,US,Consumer,2026-12-01T08:00:00Z\n"
            ",Missing PK,nopk@example.com,US,Consumer,2026-12-01T08:00:00Z\n"
        ),
        products_csv=(
            "product_id,product_name,category,unit_price,currency,updated_at\n"
            "PROD-1,Valid Item,Books,25.00,USD,2026-12-01T08:00:00Z\n"
            "PROD-NEG,Neg Item,Books,-5.00,USD,2026-12-01T08:00:00Z\n"
        ),
        orders_rows=[
            {
                "order_id": None,
                "customer_id": "CUST-1",
                "product_id": "PROD-1",
                "quantity": 1,
                "unit_price": 25.00,
                "currency": "USD",
                "order_status": "completed",
                "payment_method": "card",
                "order_timestamp": "2026-12-01T10:00:00Z",
            },
            {
                "order_id": "ORD-NEG-PRICE",
                "customer_id": "CUST-1",
                "product_id": "PROD-1",
                "quantity": 1,
                "unit_price": -10.00,
                "currency": "USD",
                "order_status": "completed",
                "payment_method": "card",
                "order_timestamp": "2026-12-01T10:00:00Z",
            },
            {
                "order_id": "ORD-BAD-DATE",
                "customer_id": "CUST-1",
                "product_id": "PROD-1",
                "quantity": 1,
                "unit_price": 25.00,
                "currency": "USD",
                "order_status": "completed",
                "payment_method": "card",
                "order_timestamp": "not-a-date",
            },
            {
                "order_id": "ORD-ORPHAN",
                "customer_id": "CUST-DOES-NOT-EXIST",
                "product_id": "PROD-1",
                "quantity": 1,
                "unit_price": 25.00,
                "currency": "USD",
                "order_status": "completed",
                "payment_method": "card",
                "order_timestamp": "2026-12-01T10:00:00Z",
            },
        ],
    )

    run_bronze(spark, pipeline_config, "2026-12-01")
    metrics = run_silver(spark, pipeline_config, "2026-12-01")

    assert metrics["customers"].silver_rows == 1
    assert metrics["customers"].quarantine_rows == 1
    assert metrics["products"].silver_rows == 1
    assert metrics["products"].quarantine_rows == 1
    assert metrics["orders"].silver_rows == 0
    assert metrics["orders"].quarantine_rows == 4

    q_orders = read_table(spark, pipeline_config.quarantine_path("orders")).collect()
    reasons = {r["order_id"]: r["error_reason"] for r in q_orders}
    assert reasons[None] == "MISSING_PRIMARY_KEY"
    assert reasons["ORD-NEG-PRICE"] == "INVALID_UNIT_PRICE"
    assert reasons["ORD-BAD-DATE"] == "INVALID_TIMESTAMP"
    assert reasons["ORD-ORPHAN"] == "ORPHANED_CUSTOMER_ID"
