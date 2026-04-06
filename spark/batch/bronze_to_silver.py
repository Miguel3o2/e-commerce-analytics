"""
Spark Batch Job — Bronze → Silver Promotion
============================================
Reads latest Bronze Parquet files from HDFS, applies cleaning,
deduplication, type casting, and null-safe transforms, then
writes to HDFS Silver layer.

Run by Airflow daily at 01:00 UTC.
Incremental: processes only partitions newer than last Silver watermark.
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
logger = logging.getLogger("bronze-to-silver")

HDFS_NAMENODE     = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000")
BRONZE_BASE       = f"{HDFS_NAMENODE}/data/bronze"
SILVER_BASE       = f"{HDFS_NAMENODE}/data/silver"

VALID_ORDER_STATUSES   = {"placed", "confirmed", "shipped", "delivered", "returned", "cancelled"}
VALID_MOVEMENT_TYPES   = {"sale", "restock", "return", "adjustment", "write_off"}
VALID_DEVICE_TYPES     = {"mobile", "desktop", "tablet"}
VALID_PAYMENT_METHODS  = {"credit_card", "debit_card", "paypal", "apple_pay", "google_pay", "bank_transfer"}


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("EcommercesBronzeToSilver")
        .master(os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"))
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-client:3.3.4")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.fs.defaultFS", HDFS_NAMENODE)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def get_processing_date() -> str:
    """Default to yesterday's date for incremental processing."""
    if len(sys.argv) > 1:
        return sys.argv[1]   # Allow override via CLI arg
    yesterday = datetime.now(timezone.utc) - timedelta(days=1)
    return yesterday.strftime("%Y-%m-%d")


# ─────────────────────────────────────────
# ORDERS: Bronze → Silver
# ─────────────────────────────────────────
def clean_orders(spark: SparkSession, event_date: str) -> DataFrame:
    logger.info("Processing orders for date=%s", event_date)

    df = spark.read.parquet(
        f"{BRONZE_BASE}/orders_raw/event_date={event_date}"
    )

    silver = (
        df
        # 1. Deduplication on natural business key
        .dropDuplicates(["order_item_id"])

        # 2. Drop rows missing critical fields
        .filter(
            F.col("order_id").isNotNull() &
            F.col("order_item_id").isNotNull() &
            F.col("customer_id").isNotNull() &
            F.col("product_id").isNotNull()
        )

        # 3. Accepted values validation
        .filter(F.col("order_status").isin(VALID_ORDER_STATUSES))
        .filter(F.col("payment_method").isin(VALID_PAYMENT_METHODS))

        # 4. Business rule — no negative prices or quantities
        .filter(F.col("unit_price") > 0)
        .filter(F.col("quantity") > 0)

        # 5. Clamp discount to valid range 0–100
        .withColumn("discount_pct",
                    F.when(F.col("discount_pct").isNull(), 0.0)
                    .when(F.col("discount_pct") < 0, 0.0)
                    .when(F.col("discount_pct") > 100, 0.0)
                    .otherwise(F.col("discount_pct")))

        # 6. Recompute revenues from source values (don't trust producer-side math)
        .withColumn("gross_revenue_clean",
                    F.round(F.col("unit_price") * F.col("quantity"), 2))
        .withColumn("net_revenue_clean",
                    F.round(
                        F.col("gross_revenue_clean") * (1 - F.col("discount_pct") / 100),
                        2
                    ))

        # 7. Standardise strings
        .withColumn("delivery_country", F.upper(F.trim(F.col("delivery_country"))))
        .withColumn("order_status", F.lower(F.trim(F.col("order_status"))))
        .withColumn("payment_method", F.lower(F.trim(F.col("payment_method"))))
        .withColumn("category", F.initcap(F.trim(F.col("category"))))

        # 8. Cast decimals
        .withColumn("unit_price",       F.col("unit_price").cast(DecimalType(12, 2)))
        .withColumn("gross_revenue",    F.col("gross_revenue_clean").cast(DecimalType(14, 2)))
        .withColumn("net_revenue",      F.col("net_revenue_clean").cast(DecimalType(14, 2)))
        .withColumn("discount_pct",     F.col("discount_pct").cast(DecimalType(5, 2)))

        # 9. Select and rename for Silver schema
        .select(
            F.col("event_id"),
            F.col("order_id"),
            F.col("order_item_id"),
            F.col("customer_id"),
            F.col("product_id"),
            F.col("product_name"),
            F.col("category"),
            F.col("brand"),
            F.col("quantity"),
            F.col("unit_price"),
            F.col("discount_pct"),
            F.col("gross_revenue"),
            F.col("net_revenue"),
            F.col("payment_method"),
            F.col("delivery_country"),
            F.col("order_status"),
            F.col("event_ts"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.lit(event_date).alias("event_date"),
            F.current_timestamp().alias("silver_processed_at"),
        )
    )

    logger.info("Orders silver rows: %d", silver.count())
    return silver


# ─────────────────────────────────────────
# USER EVENTS: Bronze → Silver
# ─────────────────────────────────────────
def clean_user_events(spark: SparkSession, event_date: str) -> DataFrame:
    logger.info("Processing user_events for date=%s", event_date)

    df = spark.read.parquet(
        f"{BRONZE_BASE}/user_events/event_date={event_date}"
    )

    silver = (
        df
        .dropDuplicates(["event_id"])
        .filter(F.col("event_id").isNotNull() & F.col("customer_id").isNotNull())
        .filter(F.col("device_type").isin(VALID_DEVICE_TYPES))
        # Normalise anonymous customer IDs
        .withColumn("is_anonymous",
                    F.col("customer_id").startswith("ANON-"))
        .withColumn("device_type",  F.lower(F.trim(F.col("device_type"))))
        .withColumn("event_type",   F.lower(F.trim(F.col("event_type"))))
        # Clean URLs — strip query strings from page_url for grouping
        .withColumn("page_url_clean",
                    F.regexp_replace(F.col("page_url"), r"\?.*$", ""))
        .select(
            "event_id", "event_type", "customer_id", "session_id",
            "product_id", "device_type", "page_url",
            F.col("page_url_clean"),
            "referrer", "search_query", "is_anonymous",
            "event_ts",
            F.lit(event_date).alias("event_date"),
            F.current_timestamp().alias("silver_processed_at"),
        )
    )

    logger.info("User events silver rows: %d", silver.count())
    return silver


# ─────────────────────────────────────────
# INVENTORY: Bronze → Silver
# ─────────────────────────────────────────
def clean_inventory(spark: SparkSession, event_date: str) -> DataFrame:
    logger.info("Processing inventory_delta for date=%s", event_date)

    df = spark.read.parquet(
        f"{BRONZE_BASE}/inventory_delta/event_date={event_date}"
    )

    silver = (
        df
        .dropDuplicates(["movement_id"])
        .filter(
            F.col("movement_id").isNotNull() &
            F.col("product_id").isNotNull()
        )
        .filter(F.col("movement_type").isin(VALID_MOVEMENT_TYPES))
        .filter(F.col("stock_after") >= 0)
        # Flag restock events for downstream alerting
        .withColumn("is_restock",
                    F.col("movement_type") == "restock")
        # Flag low-stock threshold
        .withColumn("low_stock_flag",
                    F.col("stock_after") < 20)
        .withColumn("warehouse_id", F.upper(F.trim(F.col("warehouse_id"))))
        .select(
            "event_id", "movement_id", "movement_type", "product_id",
            "product_name", "warehouse_id", "quantity_delta", "stock_after",
            "low_stock_flag", "is_restock", "event_ts",
            F.lit(event_date).alias("event_date"),
            F.current_timestamp().alias("silver_processed_at"),
        )
    )

    logger.info("Inventory silver rows: %d", silver.count())
    return silver


def write_silver(df: DataFrame, domain: str, event_date: str):
    """Overwrite the Silver partition for idempotency."""
    output_path = f"{SILVER_BASE}/{domain}/event_date={event_date}"
    logger.info("Writing Silver | path=%s", output_path)
    (
        df.write
        .mode("overwrite")
        .parquet(output_path)
    )
    logger.info("Silver write complete | domain=%s date=%s", domain, event_date)


def main():
    event_date = get_processing_date()
    logger.info("Bronze → Silver | event_date=%s", event_date)

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        orders_silver = clean_orders(spark, event_date)
        write_silver(orders_silver, "orders", event_date)

        events_silver = clean_user_events(spark, event_date)
        write_silver(events_silver, "user_events", event_date)

        inventory_silver = clean_inventory(spark, event_date)
        write_silver(inventory_silver, "inventory", event_date)

        logger.info("Bronze → Silver complete for date=%s", event_date)

    except Exception as e:
        logger.error("Bronze → Silver failed: %s", e, exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
