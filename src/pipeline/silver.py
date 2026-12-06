"""Silver layer: explicit schemas, standardization, SQL deduplication, and quarantine routing."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.config import PipelineConfig
from src.logging_utils import get_logger, timed_stage
from src.pipeline.spark_session import (
    clear_partition_if_exists,
    load_sql,
    path_exists,
    read_table,
    write_table,
)

logger = get_logger(__name__)

# Explicit contracted Silver schemas (extra schema-drift columns are excluded cleanly)
CUSTOMERS_SILVER_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), nullable=False),
        StructField("full_name", StringType(), nullable=True),
        StructField("email", StringType(), nullable=True),
        StructField("country", StringType(), nullable=True),
        StructField("segment", StringType(), nullable=True),
        StructField("updated_at", TimestampType(), nullable=False),
        StructField("_ingested_at", TimestampType(), nullable=False),
        StructField("_source_file", StringType(), nullable=False),
        StructField("batch_date", StringType(), nullable=False),
    ]
)

PRODUCTS_SILVER_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), nullable=False),
        StructField("product_name", StringType(), nullable=True),
        StructField("category", StringType(), nullable=True),
        StructField("unit_price", DecimalType(12, 2), nullable=False),
        StructField("currency", StringType(), nullable=False),
        StructField("updated_at", TimestampType(), nullable=False),
        StructField("_ingested_at", TimestampType(), nullable=False),
        StructField("_source_file", StringType(), nullable=False),
        StructField("batch_date", StringType(), nullable=False),
    ]
)

ORDERS_SILVER_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("product_id", StringType(), nullable=False),
        StructField("quantity", IntegerType(), nullable=False),
        StructField("unit_price", DecimalType(12, 2), nullable=False),
        StructField("currency", StringType(), nullable=False),
        StructField("total_amount", DecimalType(14, 2), nullable=False),
        StructField("order_status", StringType(), nullable=False),
        StructField("payment_method", StringType(), nullable=False),
        StructField("order_timestamp", TimestampType(), nullable=False),
        StructField("order_date", DateType(), nullable=False),
        StructField("_ingested_at", TimestampType(), nullable=False),
        StructField("_source_file", StringType(), nullable=False),
        StructField("batch_date", StringType(), nullable=False),
    ]
)


@dataclass(frozen=True)
class SilverEntityMetrics:
    """Row-level quality metrics produced while processing a Silver entity."""

    bronze_rows: int
    silver_rows: int
    quarantine_rows: int
    dedup_dropped_rows: int


def _parse_timestamp(col_name: str) -> Column:
    cleaned = F.trim(F.col(col_name).cast(StringType()))
    return F.coalesce(
        F.to_timestamp(cleaned, "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        F.to_timestamp(cleaned, "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(cleaned, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(cleaned),
    )


def _clean_currency_amount(col_name: str, precision: int = 12, scale: int = 2) -> Column:
    # Strip symbols such as '$' and ',' before casting; invalid strings become NULL
    cleaned = F.regexp_replace(F.trim(F.col(col_name).cast(StringType())), r"[^0-9.\-]", "")
    return F.when(F.length(cleaned) > 0, cleaned).cast(DecimalType(precision, scale))


def _empty_to_null(col_name: str) -> Column:
    trimmed = F.trim(F.col(col_name).cast(StringType()))
    return F.when(F.length(trimmed) > 0, trimmed)


def _standardize_country(col_name: str) -> Column:
    upper = F.upper(F.trim(F.col(col_name).cast(StringType())))
    return (
        F.when(upper.isin("US", "USA", "UNITED STATES", "U.S.", "U.S.A."), F.lit("US"))
        .when(upper.isin("UK", "UNITED KINGDOM", "GB", "GREAT BRITAIN"), F.lit("UK"))
        .when(upper.isin("CA", "CANADA"), F.lit("CA"))
        .when(upper.isin("DE", "GERMANY"), F.lit("DE"))
        .when(upper.isin("IN", "INDIA"), F.lit("IN"))
        .otherwise(upper)
    )


def _standardize_segment(col_name: str) -> Column:
    upper = F.upper(F.trim(F.col(col_name).cast(StringType())))
    return (
        F.when(upper == "VIP", F.lit("VIP"))
        .when(upper == "SMB", F.lit("SMB"))
        .when(upper == "ENTERPRISE", F.lit("Enterprise"))
        .when(upper == "CONSUMER", F.lit("Consumer"))
        .otherwise(F.initcap(upper))
    )


def _build_error_reason(checks: list[tuple[Column, str]], has_corrupt_col: bool) -> Column:
    reasons: list[Column] = []
    if has_corrupt_col:
        reasons.append(F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_RECORD")))
    for condition, label in checks:
        reasons.append(F.when(condition, F.lit(label)))
    return F.concat_ws("; ", *reasons)


def _deduplicate_sql(
    spark: SparkSession,
    df: DataFrame,
    view_name: str,
    pk_col: str,
    ts_col: str,
) -> DataFrame:
    df.createOrReplaceTempView(view_name)
    query = load_sql(
        "deduplicate_orders.sql",
        source_view=view_name,
        pk_col=pk_col,
        ts_col=ts_col,
    )
    return spark.sql(query).drop("_rn")


def _project_schema(df: DataFrame, schema: StructType) -> DataFrame:
    return df.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in schema.fields])


def _read_bronze_batch(
    spark: SparkSession,
    config: PipelineConfig,
    entity: str,
    batch_date: str,
) -> DataFrame:
    df = read_table(spark, config.bronze_path(entity), config.table_format)
    return df.filter(F.col("_batch_date") == batch_date)


def _write_silver_and_quarantine(
    spark: SparkSession,
    config: PipelineConfig,
    silver_df: DataFrame,
    quarantine_df: DataFrame,
    entity: str,
    batch_date: str,
) -> tuple[int, int]:
    silver_cached = silver_df.persist()
    quarantine_cached = quarantine_df.persist()
    try:
        silver_count = silver_cached.count()
        quarantine_count = quarantine_cached.count()

        silver_path = config.silver_path(entity)
        if silver_count > 0:
            write_table(
                silver_cached,
                path=silver_path,
                table_format=config.table_format,
                partition_by="batch_date",
                mode="overwrite",
            )
        else:
            clear_partition_if_exists(spark, silver_path, "batch_date", batch_date)

        quarantine_path = config.quarantine_path(entity)
        if quarantine_count > 0:
            write_table(
                quarantine_cached,
                path=quarantine_path,
                table_format=config.table_format,
                partition_by="batch_date",
                mode="overwrite",
            )
        else:
            clear_partition_if_exists(spark, quarantine_path, "batch_date", batch_date)

        return silver_count, quarantine_count
    finally:
        silver_cached.unpersist()
        quarantine_cached.unpersist()


def process_customers(
    spark: SparkSession,
    config: PipelineConfig,
    batch_date: str,
) -> SilverEntityMetrics:
    """Clean, validate, deduplicate, and split customers into Silver and Quarantine."""
    bronze_df = _read_bronze_batch(spark, config, "customers", batch_date)
    has_corrupt = "_corrupt_record" in bronze_df.columns

    staged = (
        bronze_df.withColumn("customer_id", _empty_to_null("customer_id"))
        .withColumn(
            "full_name",
            F.initcap(F.regexp_replace(F.trim(F.col("full_name").cast(StringType())), r"\s+", " ")),
        )
        .withColumn("email", F.lower(F.trim(F.col("email").cast(StringType()))))
        .withColumn("country", _standardize_country("country"))
        .withColumn("segment", _standardize_segment("segment"))
        .withColumn("updated_at_raw", F.col("updated_at").cast(StringType()))
        .withColumn("updated_at", _parse_timestamp("updated_at"))
        .withColumn("batch_date", F.col("_batch_date").cast(StringType()))
    )

    error_reason = _build_error_reason(
        checks=[
            (F.col("customer_id").isNull(), "MISSING_PRIMARY_KEY"),
            (F.col("updated_at").isNull(), "INVALID_TIMESTAMP"),
            (
                F.col("email").isNull() | ~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"),
                "INVALID_EMAIL",
            ),
        ],
        has_corrupt_col=has_corrupt,
    )
    flagged = staged.withColumn("error_reason", error_reason).persist()
    try:
        bronze_count = flagged.count()

        quarantine_df = flagged.filter(F.length(F.col("error_reason")) > 0).select(
            "customer_id",
            "full_name",
            "email",
            "country",
            "segment",
            "updated_at_raw",
            "error_reason",
            "_ingested_at",
            "_source_file",
            "batch_date",
        )

        valid_candidates = flagged.filter(F.length(F.col("error_reason")) == 0).drop(
            "error_reason", "updated_at_raw", "_batch_date"
        )
        valid_count = valid_candidates.count()

        deduped = _deduplicate_sql(
            spark,
            valid_candidates,
            view_name="valid_customers_stage",
            pk_col="customer_id",
            ts_col="updated_at",
        )
        silver_df = _project_schema(deduped, CUSTOMERS_SILVER_SCHEMA)

        silver_count, quarantine_count = _write_silver_and_quarantine(
            spark, config, silver_df, quarantine_df, "customers", batch_date
        )
        return SilverEntityMetrics(
            bronze_rows=bronze_count,
            silver_rows=silver_count,
            quarantine_rows=quarantine_count,
            dedup_dropped_rows=max(valid_count - silver_count, 0),
        )
    finally:
        flagged.unpersist()


def process_products(
    spark: SparkSession,
    config: PipelineConfig,
    batch_date: str,
) -> SilverEntityMetrics:
    """Clean, validate, deduplicate, and split products into Silver and Quarantine."""
    bronze_df = _read_bronze_batch(spark, config, "products", batch_date)
    has_corrupt = "_corrupt_record" in bronze_df.columns

    staged = (
        bronze_df.withColumn("product_id", _empty_to_null("product_id"))
        .withColumn(
            "product_name",
            F.regexp_replace(F.trim(F.col("product_name").cast(StringType())), r"\s+", " "),
        )
        .withColumn("category", F.initcap(F.trim(F.col("category").cast(StringType()))))
        .withColumn("unit_price_raw", F.col("unit_price").cast(StringType()))
        .withColumn("unit_price", _clean_currency_amount("unit_price", 12, 2))
        .withColumn("currency", F.upper(F.trim(F.col("currency").cast(StringType()))))
        .withColumn("updated_at_raw", F.col("updated_at").cast(StringType()))
        .withColumn("updated_at", _parse_timestamp("updated_at"))
        .withColumn("batch_date", F.col("_batch_date").cast(StringType()))
    )

    error_reason = _build_error_reason(
        checks=[
            (F.col("product_id").isNull(), "MISSING_PRIMARY_KEY"),
            (F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "INVALID_UNIT_PRICE"),
            (F.col("updated_at").isNull(), "INVALID_TIMESTAMP"),
        ],
        has_corrupt_col=has_corrupt,
    )
    flagged = staged.withColumn("error_reason", error_reason).persist()
    try:
        bronze_count = flagged.count()

        quarantine_df = flagged.filter(F.length(F.col("error_reason")) > 0).select(
            "product_id",
            "product_name",
            "category",
            "unit_price_raw",
            "currency",
            "updated_at_raw",
            "error_reason",
            "_ingested_at",
            "_source_file",
            "batch_date",
        )

        valid_candidates = flagged.filter(F.length(F.col("error_reason")) == 0).drop(
            "error_reason", "unit_price_raw", "updated_at_raw", "_batch_date"
        )
        valid_count = valid_candidates.count()

        deduped = _deduplicate_sql(
            spark,
            valid_candidates,
            view_name="valid_products_stage",
            pk_col="product_id",
            ts_col="updated_at",
        )
        silver_df = _project_schema(deduped, PRODUCTS_SILVER_SCHEMA)

        silver_count, quarantine_count = _write_silver_and_quarantine(
            spark, config, silver_df, quarantine_df, "products", batch_date
        )
        return SilverEntityMetrics(
            bronze_rows=bronze_count,
            silver_rows=silver_count,
            quarantine_rows=quarantine_count,
            dedup_dropped_rows=max(valid_count - silver_count, 0),
        )
    finally:
        flagged.unpersist()


def _load_valid_dimension_keys(
    spark: SparkSession,
    config: PipelineConfig,
    entity: str,
    key_col: str,
    batch_date: str,
) -> DataFrame:
    path = config.silver_path(entity)
    if not path_exists(spark, path):
        return spark.createDataFrame([], StructType([StructField(key_col, StringType(), False)]))
    return (
        read_table(spark, path, config.table_format)
        .filter(F.col("batch_date") <= batch_date)
        .select(key_col)
        .distinct()
    )


def process_orders(
    spark: SparkSession,
    config: PipelineConfig,
    batch_date: str,
) -> SilverEntityMetrics:
    """Clean, validate, deduplicate, check referential integrity, and split orders."""
    bronze_df = _read_bronze_batch(spark, config, "orders", batch_date)
    has_corrupt = "_corrupt_record" in bronze_df.columns

    staged = (
        bronze_df.withColumn("order_id", _empty_to_null("order_id"))
        .withColumn("customer_id", _empty_to_null("customer_id"))
        .withColumn("product_id", _empty_to_null("product_id"))
        .withColumn("quantity_raw", F.col("quantity").cast(StringType()))
        .withColumn("quantity", F.col("quantity").cast(IntegerType()))
        .withColumn("unit_price_raw", F.col("unit_price").cast(StringType()))
        .withColumn("unit_price", _clean_currency_amount("unit_price", 12, 2))
        .withColumn("currency", F.upper(F.trim(F.col("currency").cast(StringType()))))
        .withColumn("order_status", F.lower(F.trim(F.col("order_status").cast(StringType()))))
        .withColumn("payment_method", F.lower(F.trim(F.col("payment_method").cast(StringType()))))
        .withColumn("order_timestamp_raw", F.col("order_timestamp").cast(StringType()))
        .withColumn("order_timestamp", _parse_timestamp("order_timestamp"))
        .withColumn("order_date", F.to_date(F.col("order_timestamp")))
        .withColumn(
            "total_amount",
            F.round(F.col("quantity") * F.col("unit_price"), 2).cast(DecimalType(14, 2)),
        )
        .withColumn("batch_date", F.col("_batch_date").cast(StringType()))
    )

    stage1_error = _build_error_reason(
        checks=[
            (F.col("order_id").isNull(), "MISSING_PRIMARY_KEY"),
            (F.col("customer_id").isNull(), "MISSING_CUSTOMER_ID"),
            (F.col("product_id").isNull(), "MISSING_PRODUCT_ID"),
            (F.col("quantity").isNull() | (F.col("quantity") <= 0), "INVALID_QUANTITY"),
            (F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "INVALID_UNIT_PRICE"),
            (F.col("order_timestamp").isNull(), "INVALID_TIMESTAMP"),
        ],
        has_corrupt_col=has_corrupt,
    )
    flagged_stage1 = staged.withColumn("error_reason", stage1_error).persist()
    deduped: DataFrame | None = None
    try:
        bronze_count = flagged_stage1.count()

        quarantine_cols = [
            "order_id",
            "customer_id",
            "product_id",
            "quantity_raw",
            "unit_price_raw",
            "currency",
            "order_status",
            "payment_method",
            "order_timestamp_raw",
            "error_reason",
            "_ingested_at",
            "_source_file",
            "batch_date",
        ]
        quarantine_stage1 = flagged_stage1.filter(F.length(F.col("error_reason")) > 0).select(
            *quarantine_cols
        )

        stage1_valid = flagged_stage1.filter(F.length(F.col("error_reason")) == 0).drop(
            "error_reason", "_batch_date"
        )
        valid_before_dedup = stage1_valid.count()

        deduped = _deduplicate_sql(
            spark,
            stage1_valid,
            view_name="valid_orders_stage",
            pk_col="order_id",
            ts_col="order_timestamp",
        ).persist()
        after_dedup_count = deduped.count()

        # Referential integrity validation against cumulative Silver customers & products
        valid_customers = _load_valid_dimension_keys(
            spark, config, "customers", "customer_id", batch_date
        ).withColumn("_cust_exists", F.lit(True))
        valid_products = _load_valid_dimension_keys(
            spark, config, "products", "product_id", batch_date
        ).withColumn("_prod_exists", F.lit(True))

        checked = (
            deduped.join(valid_customers, on="customer_id", how="left")
            .join(valid_products, on="product_id", how="left")
            .withColumn(
                "error_reason",
                F.concat_ws(
                    "; ",
                    F.when(F.col("_cust_exists").isNull(), F.lit("ORPHANED_CUSTOMER_ID")),
                    F.when(F.col("_prod_exists").isNull(), F.lit("ORPHANED_PRODUCT_ID")),
                ),
            )
        )

        quarantine_stage2 = checked.filter(F.length(F.col("error_reason")) > 0).select(
            *quarantine_cols
        )
        quarantine_df = quarantine_stage1.unionByName(quarantine_stage2)

        silver_candidates = checked.filter(F.length(F.col("error_reason")) == 0)
        silver_df = _project_schema(silver_candidates, ORDERS_SILVER_SCHEMA)

        silver_count, quarantine_count = _write_silver_and_quarantine(
            spark, config, silver_df, quarantine_df, "orders", batch_date
        )
        return SilverEntityMetrics(
            bronze_rows=bronze_count,
            silver_rows=silver_count,
            quarantine_rows=quarantine_count,
            dedup_dropped_rows=max(valid_before_dedup - after_dedup_count, 0),
        )
    finally:
        flagged_stage1.unpersist()
        if deduped is not None:
            deduped.unpersist()


def run_silver(
    spark: SparkSession,
    config: PipelineConfig,
    batch_date: str,
) -> dict[str, SilverEntityMetrics]:
    """Execute Silver transformations in dependency order: customers, products, orders."""
    metrics_by_entity: dict[str, SilverEntityMetrics] = {}
    with timed_stage(logger, "silver", batch_date=batch_date) as stage_metrics:
        metrics_by_entity["customers"] = process_customers(spark, config, batch_date)
        metrics_by_entity["products"] = process_products(spark, config, batch_date)
        metrics_by_entity["orders"] = process_orders(spark, config, batch_date)
        stage_metrics["entities"] = {
            entity: {
                "bronze_rows": m.bronze_rows,
                "silver_rows": m.silver_rows,
                "quarantine_rows": m.quarantine_rows,
                "dedup_dropped_rows": m.dedup_dropped_rows,
            }
            for entity, m in metrics_by_entity.items()
        }
    return metrics_by_entity
