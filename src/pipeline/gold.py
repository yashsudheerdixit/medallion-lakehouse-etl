"""Gold layer: Star Schema (SCD Type 2 dim_customers, dim_products, fact_orders) and marts."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from src.config import PipelineConfig
from src.logging_utils import get_logger, timed_stage
from src.pipeline.spark_session import load_sql, path_exists, read_table, write_table

logger = get_logger(__name__)


def build_dim_customers(spark: SparkSession, config: PipelineConfig) -> tuple[DataFrame, int]:
    """Build SCD Type 2 dim_customers from all Silver customer snapshots."""
    silver_customers = read_table(spark, config.silver_path("customers"), config.table_format)
    silver_customers.createOrReplaceTempView("silver_customers_all")

    dim_customers = spark.sql(load_sql("dim_customers_scd2.sql"))
    row_count = dim_customers.count()
    write_table(
        dim_customers,
        path=config.gold_path("dim_customers"),
        table_format=config.table_format,
        mode="overwrite",
    )
    return dim_customers, row_count


def build_dim_products(spark: SparkSession, config: PipelineConfig) -> tuple[DataFrame, int]:
    """Build Type 1 dim_products containing the latest valid product record per product_id."""
    silver_products = read_table(spark, config.silver_path("products"), config.table_format)
    silver_products.createOrReplaceTempView("silver_products_all")

    latest_products = spark.sql(
        load_sql(
            "deduplicate_orders.sql",
            source_view="silver_products_all",
            pk_col="product_id",
            ts_col="updated_at",
        )
    ).drop("_rn")
    dim_products = latest_products.select(
        F.sha2(F.col("product_id"), 256).alias("product_sk"),
        "product_id",
        "product_name",
        "category",
        "unit_price",
        "currency",
        F.col("updated_at").alias("last_updated_at"),
        F.col("batch_date").alias("source_batch_date"),
    )
    row_count = dim_products.count()
    write_table(
        dim_products,
        path=config.gold_path("dim_products"),
        table_format=config.table_format,
        mode="overwrite",
    )
    return dim_products, row_count


def build_fact_orders(
    spark: SparkSession,
    config: PipelineConfig,
    batch_date: str,
    dim_customers: DataFrame,
    dim_products: DataFrame,
) -> int:
    """Build fact_orders for a batch date with point-in-time SCD2 customer key resolution."""
    silver_orders = read_table(spark, config.silver_path("orders"), config.table_format).filter(
        F.col("batch_date") == batch_date
    )

    pit_priority = F.when(
        (F.col("o.order_timestamp") >= F.col("c.effective_from"))
        & (F.col("c.effective_to").isNull() | (F.col("o.order_timestamp") < F.col("c.effective_to"))),
        F.lit(0),
    ).otherwise(F.lit(1))
    pit_window = Window.partitionBy(F.col("o.order_id")).orderBy(
        pit_priority.asc(),
        F.col("c.effective_from").asc(),
    )

    orders_with_customer_sk = (
        silver_orders.alias("o")
        .join(
            dim_customers.alias("c"),
            on=F.col("o.customer_id") == F.col("c.customer_id"),
            how="inner",
        )
        .select(
            F.col("o.order_id"),
            F.col("c.customer_sk"),
            F.col("o.customer_id"),
            F.col("o.product_id"),
            F.col("o.order_date"),
            F.col("o.order_timestamp"),
            F.col("o.quantity"),
            F.col("o.unit_price"),
            F.col("o.currency"),
            F.col("o.total_amount"),
            F.col("o.order_status"),
            F.col("o.payment_method"),
            F.col("o.batch_date"),
            F.row_number().over(pit_window).alias("_pit_rn"),
        )
        .filter(F.col("_pit_rn") == 1)
        .drop("_pit_rn")
    )

    fact_orders = (
        orders_with_customer_sk.alias("f")
        .join(
            dim_products.select("product_id", "product_sk").alias("p"),
            on=F.col("f.product_id") == F.col("p.product_id"),
            how="inner",
        )
        .select(
            F.col("f.order_id"),
            F.col("f.customer_sk"),
            F.col("f.customer_id"),
            F.col("p.product_sk"),
            F.col("f.product_id"),
            F.col("f.order_date"),
            F.col("f.order_timestamp"),
            F.col("f.quantity"),
            F.col("f.unit_price"),
            F.col("f.currency"),
            F.col("f.total_amount"),
            F.col("f.order_status"),
            F.col("f.payment_method"),
            F.col("f.batch_date"),
        )
    )

    row_count = fact_orders.count()
    if row_count > 0:
        write_table(
            fact_orders,
            path=config.gold_path("fact_orders"),
            table_format=config.table_format,
            partition_by="batch_date",
            mode="overwrite",
        )
    return row_count


def build_mart_daily_revenue(spark: SparkSession, config: PipelineConfig) -> int:
    """Compute mart_daily_revenue from cumulative Gold fact_orders."""
    fact_orders = read_table(spark, config.gold_path("fact_orders"), config.table_format)
    fact_orders.createOrReplaceTempView("gold_fact_orders")

    mart_df = spark.sql(load_sql("mart_daily_revenue.sql"))
    row_count = mart_df.count()
    write_table(
        mart_df,
        path=config.gold_path("mart_daily_revenue"),
        table_format=config.table_format,
        mode="overwrite",
    )
    return row_count


def build_mart_data_quality_summary(spark: SparkSession, config: PipelineConfig) -> int:
    """Compute mart_data_quality_summary across Bronze, Silver, and Quarantine tables."""
    empty_count_schema = StructType(
        [
            StructField("batch_date", StringType(), False),
            StructField("entity", StringType(), False),
            StructField("row_count", LongType(), False),
        ]
    )
    empty_err_schema = StructType(
        [
            StructField("batch_date", StringType(), False),
            StructField("entity", StringType(), False),
            StructField("top_error_reason", StringType(), True),
        ]
    )

    bronze_parts: list[DataFrame] = []
    silver_parts: list[DataFrame] = []
    quarantine_parts: list[DataFrame] = []
    top_err_parts: list[DataFrame] = []

    for entity in ("customers", "products", "orders"):
        bronze_path = config.bronze_path(entity)
        if path_exists(spark, bronze_path):
            b_counts = (
                read_table(spark, bronze_path, config.table_format)
                .groupBy(F.col("_batch_date").alias("batch_date"))
                .agg(F.count("*").cast(LongType()).alias("row_count"))
                .withColumn("entity", F.lit(entity))
                .select("batch_date", "entity", "row_count")
            )
            bronze_parts.append(b_counts)

        silver_path = config.silver_path(entity)
        if path_exists(spark, silver_path):
            s_counts = (
                read_table(spark, silver_path, config.table_format)
                .groupBy("batch_date")
                .agg(F.count("*").cast(LongType()).alias("row_count"))
                .withColumn("entity", F.lit(entity))
                .select("batch_date", "entity", "row_count")
            )
            silver_parts.append(s_counts)

        quarantine_path = config.quarantine_path(entity)
        if path_exists(spark, quarantine_path):
            q_df = read_table(spark, quarantine_path, config.table_format)
            q_counts = (
                q_df.groupBy("batch_date")
                .agg(F.count("*").cast(LongType()).alias("row_count"))
                .withColumn("entity", F.lit(entity))
                .select("batch_date", "entity", "row_count")
            )
            quarantine_parts.append(q_counts)

            err_window = Window.partitionBy("batch_date").orderBy(
                F.col("err_cnt").desc(), F.col("error_reason").asc()
            )
            top_err = (
                q_df.groupBy("batch_date", "error_reason")
                .agg(F.count("*").alias("err_cnt"))
                .withColumn("_rn", F.row_number().over(err_window))
                .filter(F.col("_rn") == 1)
                .withColumn("entity", F.lit(entity))
                .select(
                    "batch_date",
                    "entity",
                    F.col("error_reason").alias("top_error_reason"),
                )
            )
            top_err_parts.append(top_err)

    def _union_or_empty(dfs: list[DataFrame], schema: StructType) -> DataFrame:
        if not dfs:
            return spark.createDataFrame([], schema)
        result = dfs[0]
        for nxt in dfs[1:]:
            result = result.unionByName(nxt)
        return result

    bronze_all = _union_or_empty(bronze_parts, empty_count_schema).withColumnRenamed(
        "row_count", "bronze_rows"
    )
    silver_all = _union_or_empty(silver_parts, empty_count_schema).withColumnRenamed(
        "row_count", "silver_rows"
    )
    quarantine_all = _union_or_empty(quarantine_parts, empty_count_schema).withColumnRenamed(
        "row_count", "quarantine_rows"
    )
    top_err_all = _union_or_empty(top_err_parts, empty_err_schema)

    combined = (
        bronze_all.join(silver_all, on=["batch_date", "entity"], how="full_outer")
        .join(quarantine_all, on=["batch_date", "entity"], how="full_outer")
        .join(top_err_all, on=["batch_date", "entity"], how="left")
    )
    combined.createOrReplaceTempView("dq_layer_counts")

    mart_dq = spark.sql(load_sql("mart_data_quality_summary.sql"))
    row_count = mart_dq.count()
    write_table(
        mart_dq,
        path=config.gold_path("mart_data_quality_summary"),
        table_format=config.table_format,
        mode="overwrite",
    )
    return row_count


def run_gold(
    spark: SparkSession,
    config: PipelineConfig,
    batch_date: str,
) -> dict[str, int]:
    """Build Star Schema dimensions, facts, and analytical Gold marts."""
    counts: dict[str, int] = {}
    with timed_stage(logger, "gold", batch_date=batch_date) as metrics:
        dim_customers, counts["dim_customers"] = build_dim_customers(spark, config)
        dim_products, counts["dim_products"] = build_dim_products(spark, config)
        counts["fact_orders"] = build_fact_orders(
            spark, config, batch_date, dim_customers, dim_products
        )
        counts["mart_daily_revenue"] = build_mart_daily_revenue(spark, config)
        counts["mart_data_quality_summary"] = build_mart_data_quality_summary(spark, config)
        metrics["table_counts"] = counts
    return counts
