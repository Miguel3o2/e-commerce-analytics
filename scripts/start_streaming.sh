#!/usr/bin/env bash
# =============================================================
# start_streaming.sh — Submit the Spark Structured Streaming job
# =============================================================
set -euo pipefail

echo "Submitting Spark Structured Streaming job — Bronze ingestion..."

docker exec spark-master spark-submit \
    --master spark://spark-master:7077 \
    --driver-memory 1g \
    --executor-memory 2g \
    --executor-cores 2 \
    --num-executors 2 \
    --conf spark.sql.shuffle.partitions=8 \
    --packages \
        org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,\
        org.apache.hadoop:hadoop-client:3.3.4 \
    /opt/spark-apps/streaming/bronze_streaming.py

echo "Streaming job submitted. Monitor at: http://localhost:8082"
