"""Unit tests for configuration and Bronze ingestion."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.config import PipelineConfig
from src.pipeline.bronze import run_bronze
from src.pipeline.spark_session import read_table


def test_adls_config_builds_abfss_uris() -> None:
    cfg = PipelineConfig(
        storage_backend="adls",
        adls_account_name="datalakeprod",
        adls_container_name="medallion",
        adls_base_path="ecommerce",
        azure_tenant_id="tenant-123",
        azure_client_id="client-456",
        azure_client_secret="secret-789",
    )
    assert cfg.base_uri == "abfss://medallion@datalakeprod.dfs.core.windows.net/ecommerce"
    assert (
        cfg.raw_path("2026-12-01", "orders.jsonl")
        == "abfss://medallion@datalakeprod.dfs.core.windows.net/ecommerce/raw/2026-12-01/orders.jsonl"
    )
    hadoop_conf = cfg.spark_hadoop_conf()
    assert hadoop_conf["spark.hadoop.fs.azure.account.auth.type.datalakeprod.dfs.core.windows.net"] == "OAuth"


def test_adls_config_requires_credentials_when_not_managed_identity() -> None:
    with pytest.raises(ValueError, match="Missing ADLS OAuth credentials"):
        PipelineConfig(storage_backend="adls", adls_account_name="datalakeprod")


def test_bronze_adds_audit_metadata_and_handles_schema_drift(
    spark: SparkSession,
    pipeline_config: PipelineConfig,
) -> None:
    raw_dir = Path(pipeline_config.local_data_dir) / "raw" / "2026-12-01"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "customers.csv").write_text(
        "customer_id,full_name,email,country,segment,updated_at\n"
        "CUST-00001,Alice,alice@example.com,US,VIP,2026-12-01T10:00:00Z\n",
        encoding="utf-8",
    )
    (raw_dir / "products.csv").write_text(
        "product_id,product_name,category,unit_price,currency,updated_at\n"
        "PROD-0001,Headphones,Electronics,99.99,USD,2026-12-01T10:00:00Z\n",
        encoding="utf-8",
    )
    (raw_dir / "orders.jsonl").write_text(
        json.dumps(
            {
                "order_id": "ORD-1",
                "customer_id": "CUST-00001",
                "product_id": "PROD-0001",
                "quantity": 2,
                "unit_price": "$99.99",
                "currency": "usd",
                "order_status": "completed",
                "payment_method": "card",
                "order_timestamp": "2026-12-01T12:00:00Z",
                "unexpected_drift_col": "extra_value",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    counts = run_bronze(spark, pipeline_config, "2026-12-01")
    assert counts == {"customers": 1, "products": 1, "orders": 1}

    bronze_orders = read_table(spark, pipeline_config.bronze_path("orders"))
    assert "_ingested_at" in bronze_orders.columns
    assert "_source_file" in bronze_orders.columns
    assert "_batch_date" in bronze_orders.columns
    assert "unexpected_drift_col" in bronze_orders.columns
    assert bronze_orders.first()["_batch_date"] == "2026-12-01"
