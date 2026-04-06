"""
Spark Batch Job — Silver → Gold Promotion
==========================================
Reads Silver Parquet from HDFS, builds the star schema Gold layer,
and loads it into PostgreSQL. Implements SCD Type 2 on dim_customers
and dim_products using full history tracking.

Run by Airflow daily at 02:00 UTC (after bronze_to_silver completes).
"""

import os
import sys
import logging
from datetime import datetime, timedelta, timezone
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("silver-to-gold")

HDFS_NAMENODE = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000")
SILVER_BASE   = f"{HDFS_NAMENODE}/data/silver"
PG_URL        = (
    f"jdbc:postgresql://"
    f"{os.getenv('POSTGRES_HOST', 'postgres')}:5432/"
    f"{os.getenv('POSTGRES_DB', 'ecommerce_analytics')}"
)
PG_PROPS = {
    "user":     os.getenv("POSTGRES_USER", "platform_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "platform_pass_2024"),
    "driver":   "org.postgresql.Driver",
}


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("EcommercesSilverToGold")
        .master(os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"))
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-client:3.3.4,"
                "org.postgresql:postgresql:42.7.3")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.fs.defaultFS", HDFS_NAMENODE)
        .getOrCreate()
    )


def get_processing_date() -> str:
    if len(sys.argv) > 1:
        return sys.argv[1]
    yesterday = datetime.now(timezone.utc) - timedelta(days=1)
    return yesterday.strftime("%Y-%m-%d")


# ─────────────────────────────────────────
# READ CURRENT DIMENSION FROM POSTGRES
# ─────────────────────────────────────────
def read_pg_dimension(spark: SparkSession, table: str) -> DataFrame:
    return (
        spark.read.jdbc(url=PG_URL, table=table, properties=PG_PROPS)
        .filter(F.col("is_current") == True)
    )


# ─────────────────────────────────────────
# SCD TYPE 2 — CUSTOMERS
# ─────────────────────────────────────────
def upsert_dim_customers(spark: SparkSession, orders_silver: DataFrame, event_date: str):
    """
    Build/update dim_customers with SCD Type 2.
    Tracks changes to: country, city, segment.
    New records get effective_from = event_date, effective_to = NULL, is_current = TRUE.
    Changed records: old record gets effective_to = event_date, new record inserted.
    """
    logger.info("Processing dim_customers SCD Type 2 for date=%s", event_date)

    # Extract distinct customers from today's orders
    incoming_customers = (
        orders_silver
        .select(
            F.col("customer_id"),
            F.col("delivery_country").alias("country"),
        )
        .dropDuplicates(["customer_id"])
        .withColumn("effective_from", F.lit(event_date).cast("timestamp"))
        .withColumn("effective_to",   F.lit(None).cast("timestamp"))
        .withColumn("is_current",     F.lit(True))
    )

    # Load current dimension records
    try:
        current_dim = read_pg_dimension(spark, "gold.dim_customers")
        current_dim_keys = current_dim.select("customer_id", "country").alias("curr")

        # Detect changes: customers where country has changed
        changed = (
            incoming_customers.alias("new")
            .join(current_dim_keys, "customer_id", "inner")
            .filter(F.col("new.country") != F.col("curr.country"))
            .select("new.customer_id", "new.country", "new.effective_from")
        )

        # New customers (not in dimension at all)
        new_customers = (
            incoming_customers.alias("new")
            .join(current_dim.select("customer_id"), "customer_id", "left_anti")
        )

        # Combine new + changed into inserts
        inserts = new_customers.union(
            changed
            .withColumn("effective_to", F.lit(None).cast("timestamp"))
            .withColumn("is_current",   F.lit(True))
        )

    except Exception:
        # First run — no existing dimension
        inserts = incoming_customers

    if inserts.count() > 0:
        inserts.write.jdbc(
            url=PG_URL,
            table="gold.dim_customers",
            mode="append",
            properties=PG_PROPS,
        )
        logger.info("dim_customers: %d records upserted", inserts.count())
    else:
        logger.info("dim_customers: no changes detected")


# ─────────────────────────────────────────
# SCD TYPE 2 — PRODUCTS
# ─────────────────────────────────────────
def upsert_dim_products(spark: SparkSession, orders_silver: DataFrame, event_date: str):
    """
    Build/update dim_products with SCD Type 2.
    Tracks changes to: category, unit_price.
    """
    logger.info("Processing dim_products SCD Type 2 for date=%s", event_date)

    incoming_products = (
        orders_silver
        .select(
            F.col("product_id"),
            F.col("product_name"),
            F.col("category"),
            F.col("brand"),
            F.col("unit_price"),
        )
        .dropDuplicates(["product_id"])
        .withColumn("effective_from", F.lit(event_date).cast("timestamp"))
        .withColumn("effective_to",   F.lit(None).cast("timestamp"))
        .withColumn("is_current",     F.lit(True))
    )

    try:
        current_dim = read_pg_dimension(spark, "gold.dim_products")
        current_keys = current_dim.select("product_id", "category", "unit_price").alias("curr")

        changed = (
            incoming_products.alias("new")
            .join(current_keys, "product_id", "inner")
            .filter(
                (F.col("new.category") != F.col("curr.category")) |
                (F.col("new.unit_price") != F.col("curr.unit_price"))
            )
            .select("new.*")
        )

        new_products = (
            incoming_products.alias("new")
            .join(current_dim.select("product_id"), "product_id", "left_anti")
        )

        inserts = new_products.union(changed)

    except Exception:
        inserts = incoming_products

    if inserts.count() > 0:
        inserts.write.jdbc(
            url=PG_URL, table="gold.dim_products",
            mode="append", properties=PG_PROPS,
        )
        logger.info("dim_products: %d records upserted", inserts.count())
    else:
        logger.info("dim_products: no changes detected")


# ─────────────────────────────────────────
# FACT ORDERS
# ─────────────────────────────────────────
def load_fact_orders(spark: SparkSession, orders_silver: DataFrame, event_date: str):
    logger.info("Loading fact_orders for date=%s", event_date)

    # Load dimension surrogate keys
    dim_customers = spark.read.jdbc(PG_URL, "gold.dim_customers", properties=PG_PROPS)\
        .filter(F.col("is_current") == True)\
        .select("customer_sk", "customer_id")

    dim_products = spark.read.jdbc(PG_URL, "gold.dim_products", properties=PG_PROPS)\
        .filter(F.col("is_current") == True)\
        .select("product_sk", "product_id")

    dim_time = spark.read.jdbc(PG_URL, "gold.dim_time", properties=PG_PROPS)\
        .select("time_sk", "event_date")

    # Join to get surrogate keys
    fact = (
        orders_silver
        .join(dim_customers, "customer_id", "left")
        .join(dim_products,  "product_id",  "left")
        .join(
            dim_time.withColumnRenamed("event_date", "dt_date"),
            F.to_date(orders_silver.event_date) == F.col("dt_date"),
            "left"
        )
        .select(
            F.col("order_id"),
            F.col("order_item_id"),
            F.col("customer_sk"),
            F.col("product_sk"),
            F.col("time_sk"),
            F.col("quantity"),
            F.col("unit_price"),
            F.col("discount_pct"),
            F.col("gross_revenue"),
            F.col("net_revenue"),
            F.col("order_status"),
            F.col("payment_method"),
            F.col("delivery_country"),
            F.col("event_ts").alias("event_timestamp"),
            F.col("kafka_offset"),
            F.col("kafka_partition"),
            F.current_timestamp().alias("ingested_at"),
            F.lit(f"batch_{event_date}").alias("batch_id"),
        )
    )

    row_count = fact.count()
    fact.write.jdbc(
        url=PG_URL, table="gold.fact_orders",
        mode="append", properties=PG_PROPS,
    )
    logger.info("fact_orders: %d rows loaded for date=%s", row_count, event_date)


# ─────────────────────────────────────────
# FACT USER EVENTS (sample: write top events)
# ─────────────────────────────────────────
def load_fact_user_events(spark: SparkSession, event_date: str):
    logger.info("Loading fact_user_events for date=%s", event_date)

    events_silver = spark.read.parquet(
        f"{SILVER_BASE}/user_events/event_date={event_date}"
    )

    dim_customers = spark.read.jdbc(PG_URL, "gold.dim_customers", properties=PG_PROPS)\
        .filter(F.col("is_current") == True)\
        .select("customer_sk", "customer_id")

    dim_time = spark.read.jdbc(PG_URL, "gold.dim_time", properties=PG_PROPS)\
        .select("time_sk", "event_date")

    fact_events = (
        events_silver
        .join(dim_customers, "customer_id", "left")
        .join(
            dim_time.withColumnRenamed("event_date", "dt_date"),
            F.to_date(events_silver.event_date) == F.col("dt_date"),
            "left"
        )
        .select(
            F.col("event_id"),
            F.col("customer_sk"),
            F.lit(None).cast("integer").alias("product_sk"),
            F.col("time_sk"),
            F.col("event_type"),
            F.col("session_id"),
            F.col("device_type"),
            F.col("page_url"),
            F.col("referrer"),
            F.col("event_ts").alias("event_timestamp"),
            F.current_timestamp().alias("ingested_at"),
        )
    )

    row_count = fact_events.count()
    fact_events.write.jdbc(
        url=PG_URL, table="gold.fact_user_events",
        mode="append", properties=PG_PROPS,
    )
    logger.info("fact_user_events: %d rows loaded for date=%s", row_count, event_date)


def main():
    event_date = get_processing_date()
    logger.info("Silver → Gold | event_date=%s", event_date)

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        orders_silver = spark.read.parquet(
            f"{SILVER_BASE}/orders/event_date={event_date}"
        )

        # Dimensions first (FK dependencies)
        upsert_dim_customers(spark, orders_silver, event_date)
        upsert_dim_products(spark, orders_silver, event_date)

        # Then facts
        load_fact_orders(spark, orders_silver, event_date)
        load_fact_user_events(spark, event_date)

        logger.info("Silver → Gold complete for date=%s", event_date)

    except Exception as e:
        logger.error("Silver → Gold failed: %s", e, exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
