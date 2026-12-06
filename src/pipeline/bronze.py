"""Bronze layer: raw ingestion into Parquet/Delta with audit metadata columns."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import PipelineConfig
from src.logging_utils import get_logger, timed_stage
from src.pipeline.spark_session import write_table

logger = get_logger(__name__)


@dataclass(frozen=True)
class BronzeSourceSpec:
    """Metadata describing a raw source file and its target Bronze table."""

    entity: str
    filename: str
    file_format: str  # "csv" or "json"


BRONZE_SOURCES: tuple[BronzeSourceSpec, ...] = (
    BronzeSourceSpec(entity="customers", filename="customers.csv", file_format="csv"),
    BronzeSourceSpec(entity="products", filename="products.csv", file_format="csv"),
    BronzeSourceSpec(entity="orders", filename="orders.jsonl", file_format="json"),
)


def _read_raw_entity(spark: SparkSession, source_path: str, file_format: str) -> DataFrame:
    if file_format == "csv":
        return (
            spark.read.option("header", "true")
            .option("inferSchema", "false")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .csv(source_path)
        )
    if file_format == "json":
        # primitivesAsString preserves mixed raw values like 49.99 and "$49.99" without nullifying
        return (
            spark.read.option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .option("primitivesAsString", "true")
            .json(source_path)
        )
    raise ValueError(f"Unsupported raw file format: {file_format}")


def ingest_entity_to_bronze(
    spark: SparkSession,
    config: PipelineConfig,
    spec: BronzeSourceSpec,
    batch_date: str,
) -> int:
    """Ingest a single raw entity file for a batch date into the Bronze zone."""
    source_path = config.raw_path(batch_date, spec.filename)
    target_path = config.bronze_path(spec.entity)

    raw_df = _read_raw_entity(spark, source_path, spec.file_format)
    bronze_df = (
        raw_df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_date", F.lit(batch_date))
    )

    row_count = bronze_df.count()
    write_table(
        bronze_df,
        path=target_path,
        table_format=config.table_format,
        partition_by="_batch_date",
        mode="overwrite",
    )
    return row_count


def run_bronze(
    spark: SparkSession,
    config: PipelineConfig,
    batch_date: str,
) -> dict[str, int]:
    """Run Bronze ingestion for all configured raw entities for a batch date."""
    counts: dict[str, int] = {}
    with timed_stage(logger, "bronze", batch_date=batch_date) as metrics:
        for spec in BRONZE_SOURCES:
            count = ingest_entity_to_bronze(spark, config, spec, batch_date)
            counts[spec.entity] = count
        metrics["row_counts"] = counts
    return counts
