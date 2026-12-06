"""Tests for Gold Star Schema, SCD Type 2, referential integrity, and batch idempotency."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.config import PipelineConfig
from src.pipeline.run_pipeline import run_batch
from src.pipeline.spark_session import read_table


def _seed_two_days(base_dir: Path) -> None:
    day1 = base_dir / "raw" / "2026-12-01"
    day1.mkdir(parents=True, exist_ok=True)
    (day1 / "customers.csv").write_text(
        "customer_id,full_name,email,country,segment,updated_at\n"
        "CUST-1,Alice,alice@example.com,US,Consumer,2026-12-01T08:00:00Z\n",
        encoding="utf-8",
    )
    (day1 / "products.csv").write_text(
        "product_id,product_name,category,unit_price,currency,updated_at\n"
        "PROD-1,Keyboard,Electronics,100.00,USD,2026-12-01T08:00:00Z\n",
        encoding="utf-8",
    )
    (day1 / "orders.jsonl").write_text(
        json.dumps(
            {
                "order_id": "ORD-1",
                "customer_id": "CUST-1",
                "product_id": "PROD-1",
                "quantity": 1,
                "unit_price": 100.00,
                "currency": "USD",
                "order_status": "completed",
                "payment_method": "card",
                "order_timestamp": "2026-12-01T12:00:00Z",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    day2 = base_dir / "raw" / "2026-12-02"
    day2.mkdir(parents=True, exist_ok=True)
    # Customer CUST-1 upgrades from Consumer -> VIP on Day 2 (triggers SCD Type 2 new version)
    (day2 / "customers.csv").write_text(
        "customer_id,full_name,email,country,segment,updated_at\n"
        "CUST-1,Alice,alice@example.com,US,VIP,2026-12-02T09:00:00Z\n",
        encoding="utf-8",
    )
    (day2 / "products.csv").write_text(
        "product_id,product_name,category,unit_price,currency,updated_at\n"
        "PROD-1,Keyboard,Electronics,100.00,USD,2026-12-02T08:00:00Z\n",
        encoding="utf-8",
    )
    (day2 / "orders.jsonl").write_text(
        json.dumps(
            {
                "order_id": "ORD-2",
                "customer_id": "CUST-1",
                "product_id": "PROD-1",
                "quantity": 2,
                "unit_price": 100.00,
                "currency": "USD",
                "order_status": "completed",
                "payment_method": "card",
                "order_timestamp": "2026-12-02T15:00:00Z",
            }
        )
        + "\n",
        encoding="utf-8",
    )


def test_gold_scd2_and_star_schema_referential_integrity(
    spark: SparkSession,
    pipeline_config: PipelineConfig,
) -> None:
    _seed_two_days(pipeline_config.local_data_dir)
    run_batch(spark, pipeline_config, "2026-12-01")
    run_batch(spark, pipeline_config, "2026-12-02")

    dim_customers = read_table(spark, pipeline_config.gold_path("dim_customers")).orderBy(
        "effective_from"
    )
    versions = dim_customers.collect()
    assert len(versions) == 2
    assert versions[0]["segment"] == "Consumer"
    assert versions[0]["is_current"] is False
    assert versions[1]["segment"] == "VIP"
    assert versions[1]["is_current"] is True
    assert versions[1]["effective_to"] is None
    assert versions[0]["effective_to"] == versions[1]["effective_from"]

    dim_products = read_table(spark, pipeline_config.gold_path("dim_products"))
    fact_orders = read_table(spark, pipeline_config.gold_path("fact_orders"))
    assert fact_orders.count() == 2

    # Point-in-time SK linking: ORD-1 -> Consumer version, ORD-2 -> VIP version
    facts_by_id = {r["order_id"]: r for r in fact_orders.collect()}
    assert facts_by_id["ORD-1"]["customer_sk"] == versions[0]["customer_sk"]
    assert facts_by_id["ORD-2"]["customer_sk"] == versions[1]["customer_sk"]

    # Referential integrity: 0 orphan customer_sk or product_sk in fact_orders
    orphan_customers = fact_orders.join(dim_customers, on="customer_sk", how="left_anti").count()
    orphan_products = fact_orders.join(dim_products, on="product_sk", how="left_anti").count()
    assert orphan_customers == 0
    assert orphan_products == 0


def test_rerunning_batch_is_idempotent(
    spark: SparkSession,
    pipeline_config: PipelineConfig,
) -> None:
    _seed_two_days(pipeline_config.local_data_dir)
    run_batch(spark, pipeline_config, "2026-12-01")
    run_batch(spark, pipeline_config, "2026-12-02")

    # Re-run Day 2 twice (simulating retry after failure or duplicate Airflow trigger)
    run_batch(spark, pipeline_config, "2026-12-02")

    assert read_table(spark, pipeline_config.bronze_path("orders")).count() == 2
    assert read_table(spark, pipeline_config.silver_path("orders")).count() == 2
    assert read_table(spark, pipeline_config.gold_path("dim_customers")).count() == 2
    assert read_table(spark, pipeline_config.gold_path("fact_orders")).count() == 2
    assert (
        read_table(spark, pipeline_config.gold_path("fact_orders"))
        .select(F.countDistinct("order_id"))
        .first()[0]
        == 2
    )
