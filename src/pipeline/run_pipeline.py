"""CLI entrypoint orchestrating Bronze -> Silver -> Gold Medallion Lakehouse runs."""

from __future__ import annotations

import argparse
from dataclasses import dataclass

from pyspark.sql import SparkSession

from src.config import DEFAULT_BATCH_DATES, PipelineConfig
from src.logging_utils import get_logger, log_event, timed_stage
from src.pipeline.bronze import run_bronze
from src.pipeline.gold import run_gold
from src.pipeline.silver import SilverEntityMetrics, run_silver
from src.pipeline.spark_session import create_spark_session

logger = get_logger(__name__)


@dataclass(frozen=True)
class BatchRunReport:
    """Structured summary of row counts across all Medallion layers for a single batch."""

    batch_date: str
    bronze_counts: dict[str, int]
    silver_metrics: dict[str, SilverEntityMetrics]
    gold_counts: dict[str, int]


def run_batch(
    spark: SparkSession,
    config: PipelineConfig,
    batch_date: str,
) -> BatchRunReport:
    """Execute Bronze -> Silver -> Gold sequentially for a single batch date."""
    with timed_stage(logger, "batch_pipeline", batch_date=batch_date):
        bronze_counts = run_bronze(spark, config, batch_date)
        silver_metrics = run_silver(spark, config, batch_date)
        gold_counts = run_gold(spark, config, batch_date)
    return BatchRunReport(
        batch_date=batch_date,
        bronze_counts=bronze_counts,
        silver_metrics=silver_metrics,
        gold_counts=gold_counts,
    )


def run_pipeline(
    batch_dates: list[str],
    config: PipelineConfig | None = None,
) -> list[BatchRunReport]:
    """Run the full Medallion pipeline across one or more batch dates."""
    cfg = config or PipelineConfig.from_env()
    spark = create_spark_session(cfg)
    reports: list[BatchRunReport] = []
    try:
        log_event(
            logger,
            "Initialized SparkSession for Medallion pipeline",
            storage_backend=cfg.storage_backend,
            table_format=cfg.table_format,
            base_uri=cfg.base_uri,
            batch_dates=batch_dates,
        )
        for batch_date in batch_dates:
            reports.append(run_batch(spark, cfg, batch_date))
    finally:
        spark.stop()
    return reports


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the Bronze -> Silver -> Gold Medallion Lakehouse ETL pipeline."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--batch-date",
        help="Single batch date (YYYY-MM-DD) to process, e.g. 2026-12-01.",
    )
    group.add_argument(
        "--all-batches",
        action="store_true",
        help="Process all default batch dates sequentially.",
    )
    parser.add_argument(
        "--batches",
        nargs="+",
        help="Optional explicit list of batch dates to process with --all-batches.",
    )
    args = parser.parse_args()

    if args.batch_date:
        target_batches = [args.batch_date]
    else:
        target_batches = args.batches if args.batches else list(DEFAULT_BATCH_DATES)

    reports = run_pipeline(target_batches)
    for report in reports:
        log_event(
            logger,
            "Batch pipeline finished",
            batch_date=report.batch_date,
            bronze=report.bronze_counts,
            silver={k: v.silver_rows for k, v in report.silver_metrics.items()},
            quarantine={k: v.quarantine_rows for k, v in report.silver_metrics.items()},
            gold=report.gold_counts,
        )


if __name__ == "__main__":
    main()
