"""Export Gold and Quarantine Lakehouse metrics into JSON for the static observability UI."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import PipelineConfig
from src.logging_utils import get_logger, log_event
from src.pipeline.spark_session import create_spark_session, path_exists, read_table

logger = get_logger(__name__)


def _json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _rows_to_dicts(df: DataFrame) -> list[dict[str, Any]]:
    return [{k: _json_safe(v) for k, v in row.asDict().items()} for row in df.collect()]


def export_dashboard_metrics(
    spark: SparkSession,
    config: PipelineConfig,
    output_path: Path = Path("docs/data/lakehouse_metrics.json"),
) -> dict[str, Any]:
    """Query persisted Bronze/Silver/Quarantine/Gold tables and export dashboard JSON."""
    layer_counts: dict[str, dict[str, int]] = {
        "bronze": {},
        "silver": {},
        "quarantine": {},
        "gold": {},
    }

    for entity in ("customers", "products", "orders"):
        for layer, path_fn in (
            ("bronze", config.bronze_path),
            ("silver", config.silver_path),
            ("quarantine", config.quarantine_path),
        ):
            target = path_fn(entity)
            layer_counts[layer][entity] = (
                read_table(spark, target, config.table_format).count()
                if path_exists(spark, target)
                else 0
            )

    for gold_table in (
        "dim_customers",
        "dim_products",
        "fact_orders",
        "mart_daily_revenue",
        "mart_data_quality_summary",
    ):
        target = config.gold_path(gold_table)
        layer_counts["gold"][gold_table] = (
            read_table(spark, target, config.table_format).count()
            if path_exists(spark, target)
            else 0
        )

    dq_summary = _rows_to_dicts(
        read_table(
            spark, config.gold_path("mart_data_quality_summary"), config.table_format
        ).orderBy("batch_date", "entity")
    )

    daily_revenue = _rows_to_dicts(
        read_table(spark, config.gold_path("mart_daily_revenue"), config.table_format).orderBy(
            "order_date", "currency", F.col("gross_revenue").desc()
        )
    )

    # Aggregate quarantine counts by entity + error_reason
    quarantine_breakdown: list[dict[str, Any]] = []
    for entity in ("customers", "products", "orders"):
        q_path = config.quarantine_path(entity)
        if path_exists(spark, q_path):
            q_agg = (
                read_table(spark, q_path, config.table_format)
                .groupBy("error_reason")
                .agg(F.count("*").alias("count"))
                .orderBy(F.col("count").desc(), F.col("error_reason").asc())
                .withColumn("entity", F.lit(entity))
                .select("entity", "error_reason", "count")
            )
            quarantine_breakdown.extend(_rows_to_dicts(q_agg))

    # Sample multi-version SCD Type 2 customer histories (customers with >= 2 versions)
    dim_cust = read_table(spark, config.gold_path("dim_customers"), config.table_format)
    multi_version_ids = (
        dim_cust.groupBy("customer_id")
        .agg(F.count("*").alias("version_count"))
        .filter(F.col("version_count") >= 2)
        .orderBy(F.col("version_count").desc(), F.col("customer_id").asc())
        .limit(5)
        .select("customer_id")
    )
    scd2_samples = _rows_to_dicts(
        dim_cust.join(multi_version_ids, on="customer_id", how="inner")
        .select(
            "customer_id",
            "full_name",
            "email",
            "country",
            "segment",
            "effective_from",
            "effective_to",
            "is_current",
            "source_batch_date",
        )
        .orderBy("customer_id", "effective_from")
    )

    # Daily revenue totals rolled up by order_date + order_status across currencies
    fact_orders = read_table(spark, config.gold_path("fact_orders"), config.table_format)
    payment_mix = _rows_to_dicts(
        fact_orders.groupBy("payment_method")
        .agg(
            F.count("*").alias("orders"),
            F.round(F.sum("total_amount"), 2).alias("total_amount"),
        )
        .orderBy(F.col("orders").desc())
    )

    payload: dict[str, Any] = {
        "exported_at": datetime.now(UTC).isoformat(),
        "layer_counts": layer_counts,
        "data_quality_summary": dq_summary,
        "daily_revenue": daily_revenue,
        "quarantine_breakdown": quarantine_breakdown,
        "payment_mix": payment_mix,
        "scd2_samples": scd2_samples,
    }

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    log_event(logger, "Exported dashboard metrics JSON", output_path=str(output_path))
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Export Medallion Lakehouse metrics to JSON for the static dashboard."
    )
    parser.add_argument(
        "--output",
        default="docs/data/lakehouse_metrics.json",
        help="Destination JSON path (default: docs/data/lakehouse_metrics.json).",
    )
    args = parser.parse_args()

    cfg = PipelineConfig.from_env()
    spark = create_spark_session(cfg)
    try:
        export_dashboard_metrics(spark, cfg, output_path=Path(args.output))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
