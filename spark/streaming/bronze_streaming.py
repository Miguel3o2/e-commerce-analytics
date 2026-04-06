"""
Spark Structured Streaming — Bronze Layer Ingestion
====================================================
Reads from 3 Kafka topics simultaneously using Spark Structured Streaming.
Applies schema validation, deduplication via watermarking, and writes to
HDFS Bronze in Parquet format, partitioned by event_date.

Topics consumed:
  - orders_raw      → /data/bronze/orders_raw/event_date=YYYY-MM-DD/
  - user_events     → /data/bronze/user_events/event_date=YYYY-MM-DD/
  - inventory_delta → /data/bronze/inventory_delta/event_date=YYYY-MM-DD/

Trigger: 5-minute micro-batches (ProcessingTime)
Checkpoint: /checkpoints/streaming/{topic}
"""

import os
import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, FloatType, BooleanType, TimestampType,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("streaming-bronze")

# ─────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────
KAFKA_BROKERS    = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9093,kafka-3:9094")
HDFS_BASE        = os.getenv("HDFS_BRONZE_PATH",  "hdfs://namenode:9000/data/bronze")
CHECKPOINT_BASE  = os.getenv("HDFS_CHECKPOINT_PATH", "hdfs://namenode:9000/checkpoints/streaming")
TRIGGER_INTERVAL = os.getenv("SPARK_TRIGGER_INTERVAL", "5 minutes")
WATERMARK_DELAY  = "10 minutes"   # Allow late events up to 10 min


# ─────────────────────────────────────────
# SCHEMAS
# ─────────────────────────────────────────
orders_schema = StructType([
    StructField("event_id",         StringType(),  True),
    StructField("event_type",       StringType(),  True),
    StructField("order_id",         StringType(),  True),
    StructField("order_item_id",    StringType(),  True),
    StructField("customer_id",      StringType(),  True),
    StructField("product_id",       StringType(),  True),
    StructField("product_name",     StringType(),  True),
    StructField("category",         StringType(),  True),
    StructField("brand",            StringType(),  True),
    StructField("quantity",         IntegerType(), True),
    StructField("unit_price",       FloatType(),   True),
    StructField("discount_pct",     FloatType(),   True),
    StructField("gross_revenue",    FloatType(),   True),
    StructField("net_revenue",      FloatType(),   True),
    StructField("payment_method",   StringType(),  True),
    StructField("delivery_country", StringType(),  True),
    StructField("order_status",     StringType(),  True),
    StructField("event_timestamp",  StringType(),  True),
    StructField("schema_version",   StringType(),  True),
])

user_events_schema = StructType([
    StructField("event_id",        StringType(), True),
    StructField("event_type",      StringType(), True),
    StructField("customer_id",     StringType(), True),
    StructField("session_id",      StringType(), True),
    StructField("product_id",      StringType(), True),
    StructField("device_type",     StringType(), True),
    StructField("page_url",        StringType(), True),
    StructField("referrer",        StringType(), True),
    StructField("search_query",    StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("schema_version",  StringType(), True),
])

inventory_schema = StructType([
    StructField("event_id",        StringType(),  True),
    StructField("movement_id",     StringType(),  True),
    StructField("movement_type",   StringType(),  True),
    StructField("product_id",      StringType(),  True),
    StructField("product_name",    StringType(),  True),
    StructField("warehouse_id",    StringType(),  True),
    StructField("quantity_delta",  IntegerType(), True),
    StructField("stock_after",     IntegerType(), True),
    StructField("low_stock_flag",  BooleanType(), True),
    StructField("event_timestamp", StringType(),  True),
    StructField("schema_version",  StringType(),  True),
])


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("EcommerceBronzeStreaming")
        .master(os.getenv("SPARK_MASTER_URL", "local[2]"))
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
                "org.apache.hadoop:hadoop-client:3.3.4")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_BASE)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
        # Write parquet with snappy compression
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
        # Adaptive query execution
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession, topic: str):
    """Return a raw Kafka DataFrame for a given topic."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 50000)   # Back-pressure: max 50k msgs/batch
        .load()
        .selectExpr(
            "CAST(key AS STRING)          AS kafka_key",
            "CAST(value AS STRING)        AS raw_json",
            "topic                        AS kafka_topic",
            "partition                    AS kafka_partition",
            "offset                       AS kafka_offset",
            "timestamp                    AS kafka_timestamp",
        )
    )


def parse_and_validate(raw_df, schema: StructType, id_col: str):
    """
    Parse JSON, cast event_timestamp, add partition columns,
    apply watermark for deduplication, and drop malformed rows.
    """
    parsed = (
        raw_df
        .withColumn("data", F.from_json(F.col("raw_json"), schema))
        # Drop rows where JSON parsing completely failed
        .filter(F.col("data").isNotNull())
        .filter(F.col(f"data.{id_col}").isNotNull())
        # Flatten the struct
        .select("kafka_key", "kafka_topic", "kafka_partition", "kafka_offset",
                "kafka_timestamp", "data.*")
        # Cast event_timestamp to proper timestamp type
        .withColumn("event_ts",
                    F.to_timestamp(F.col("event_timestamp"),
                                   "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"))
        # Drop records with unparseable timestamps
        .filter(F.col("event_ts").isNotNull())
        # Watermark for stateful deduplication (handles late arrivals up to 10 min)
        .withWatermark("event_ts", WATERMARK_DELAY)
        # Partition columns for HDFS path
        .withColumn("event_date", F.to_date(F.col("event_ts")))
        .withColumn("event_hour", F.hour(F.col("event_ts")))
        # Pipeline audit columns
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("pipeline_version", F.lit("1.0"))
    )

    # Deduplicate within the watermark window on event_id
    deduped = parsed.dropDuplicates([id_col, "event_date"])

    return deduped


def write_bronze(df, topic_name: str, id_col: str):
    """Write validated stream to HDFS Bronze as Parquet."""
    output_path = f"{HDFS_BASE}/{topic_name}"
    checkpoint_path = f"{CHECKPOINT_BASE}/{topic_name}"

    return (
        df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_path)
        .partitionBy("event_date", "event_hour")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


def main():
    logger.info("Starting Spark Structured Streaming — Bronze ingestion")
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # ── ORDERS STREAM ────────────────────────────────
    orders_raw = read_kafka_stream(spark, "orders_raw")
    orders_validated = parse_and_validate(orders_raw, orders_schema, "event_id")
    orders_query = write_bronze(orders_validated, "orders_raw", "event_id")
    logger.info("Orders stream started | output=%s/orders_raw", HDFS_BASE)

    # ── USER EVENTS STREAM ───────────────────────────
    events_raw = read_kafka_stream(spark, "user_events")
    events_validated = parse_and_validate(events_raw, user_events_schema, "event_id")
    events_query = write_bronze(events_validated, "user_events", "event_id")
    logger.info("User events stream started | output=%s/user_events", HDFS_BASE)

    # ── INVENTORY STREAM ─────────────────────────────
    inventory_raw = read_kafka_stream(spark, "inventory_delta")
    inventory_validated = parse_and_validate(inventory_raw, inventory_schema, "event_id")
    inventory_query = write_bronze(inventory_validated, "inventory_delta", "event_id")
    logger.info("Inventory stream started | output=%s/inventory_delta", HDFS_BASE)

    logger.info(
        "All 3 streaming queries active. Trigger interval: %s", TRIGGER_INTERVAL
    )

    # Wait for all queries to terminate (or fail)
    try:
        spark.streams.awaitAnyTermination()
    except Exception as e:
        logger.error("Streaming query terminated with error: %s", e)
        # Gracefully stop remaining queries
        for q in [orders_query, events_query, inventory_query]:
            if q.isActive:
                q.stop()
        sys.exit(1)


if __name__ == "__main__":
    main()
