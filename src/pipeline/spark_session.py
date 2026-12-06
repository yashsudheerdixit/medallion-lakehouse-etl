"""SparkSession factory and shared storage I/O helpers."""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.config import PipelineConfig

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"


def load_sql(filename: str, **params: str) -> str:
    """Load a Spark SQL template from sql/ and format any named placeholders."""
    sql_path = SQL_DIR / filename
    template = sql_path.read_text(encoding="utf-8")
    return template.format(**params) if params else template


def create_spark_session(config: PipelineConfig) -> SparkSession:
    """Build a SparkSession configured for idempotent Medallion Lakehouse execution."""
    if config.spark_master.startswith("local"):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(config.spark_app_name)
        .master(config.spark_master)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.parquet.mergeSchema", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
    )
    if config.spark_master.startswith("local"):
        builder = builder.config("spark.pyspark.python", sys.executable).config(
            "spark.pyspark.driver.python", sys.executable
        )

    if config.table_format == "delta":
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )

    for key, value in config.spark_hadoop_conf().items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_table(
    df: DataFrame,
    path: str,
    table_format: str = "parquet",
    partition_by: str | list[str] | None = None,
    mode: str = "overwrite",
) -> None:
    """Persist a DataFrame using dynamic partition overwrite or full table overwrite."""
    writer = df.write.format(table_format).mode(mode)
    if table_format == "parquet":
        writer = writer.option("mergeSchema", "true")
    elif table_format == "delta":
        writer = writer.option("mergeSchema", "true")
        if mode == "overwrite" and partition_by is None:
            writer = writer.option("overwriteSchema", "true")
    if partition_by:
        cols = [partition_by] if isinstance(partition_by, str) else partition_by
        writer = writer.partitionBy(*cols)
    writer.save(path)


def read_table(
    spark: SparkSession,
    path: str,
    table_format: str = "parquet",
) -> DataFrame:
    """Read a persisted Parquet or Delta table with schema merging enabled."""
    reader = spark.read.format(table_format)
    if table_format == "parquet":
        reader = reader.option("mergeSchema", "true")
    return reader.load(path)


def path_exists(spark: SparkSession, uri: str) -> bool:
    """Check whether a local or distributed (abfss://) path exists via Hadoop FS."""
    if not uri.startswith(("abfss://", "wasbs://", "s3a://", "gs://", "hdfs://")):
        return Path(uri).exists()
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    jpath = jvm.org.apache.hadoop.fs.Path(uri)
    fs = jpath.getFileSystem(hadoop_conf)
    return bool(fs.exists(jpath))


def clear_partition_if_exists(
    spark: SparkSession,
    table_path: str,
    partition_col: str,
    partition_val: str,
) -> None:
    """Remove an empty partition directory so dynamic overwrite remains idempotent on 0-row runs."""
    partition_dir = f"{table_path.rstrip('/')}/{partition_col}={partition_val}"
    if not partition_dir.startswith(("abfss://", "wasbs://", "s3a://", "gs://", "hdfs://")):
        local_dir = Path(partition_dir)
        if local_dir.exists():
            shutil.rmtree(local_dir)
        return
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    jpath = jvm.org.apache.hadoop.fs.Path(partition_dir)
    fs = jpath.getFileSystem(hadoop_conf)
    if fs.exists(jpath):
        fs.delete(jpath, True)
