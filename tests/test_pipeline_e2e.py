"""End-to-end integration test using the synthetic messy data generator."""

from __future__ import annotations

from pyspark.sql import SparkSession

from src.config import PipelineConfig
from src.generate_data import generate_dataset
from src.pipeline.run_pipeline import run_batch
from src.pipeline.spark_session import read_table


def test_end_to_end_generated_dataset_pipeline(
    spark: SparkSession,
    pipeline_config: PipelineConfig,
) -> None:
    batches = ("2026-12-01", "2026-12-02", "2026-12-03")
    raw_summary = generate_dataset(
        output_dir=pipeline_config.local_data_dir / "raw",
        batch_dates=batches,
        seed=7,
    )
    total_raw_rows = sum(v["total"] for v in raw_summary.values())
    assert total_raw_rows >= 10_000

    for batch_date in batches:
        run_batch(spark, pipeline_config, batch_date)

    fact_orders = read_table(spark, pipeline_config.gold_path("fact_orders"))
    dim_customers = read_table(spark, pipeline_config.gold_path("dim_customers"))
    dim_products = read_table(spark, pipeline_config.gold_path("dim_products"))
    mart_rev = read_table(spark, pipeline_config.gold_path("mart_daily_revenue"))
    mart_dq = read_table(spark, pipeline_config.gold_path("mart_data_quality_summary"))

    assert fact_orders.count() > 9_000
    assert dim_customers.count() >= 2_000
    assert dim_products.count() >= 500
    assert mart_rev.count() > 0
    assert mart_dq.count() == 9  # 3 batch dates x 3 entities

    # Verify full Star Schema referential integrity on generated messy dataset
    assert fact_orders.join(dim_customers, on="customer_sk", how="left_anti").count() == 0
    assert fact_orders.join(dim_products, on="product_sk", how="left_anti").count() == 0
