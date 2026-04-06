#!/usr/bin/env bash
# =============================================================
# start.sh — Bring up the full platform in the correct order
# =============================================================
set -euo pipefail

echo "========================================"
echo " E-Commerce Analytics Platform — Start  "
echo "========================================"

# 1. Copy env file if .env doesn't exist
if [ ! -f .env ]; then
    echo "[1/7] Creating .env from .env.example..."
    cp .env.example .env
    echo "      → Edit .env before going to production!"
else
    echo "[1/7] .env already exists — skipping"
fi

# 2. Start core infrastructure (Zookeeper + Kafka + HDFS + PostgreSQL)
echo "[2/7] Starting Zookeeper, Kafka brokers, HDFS, PostgreSQL..."
docker compose up -d zookeeper kafka-1 kafka-2 kafka-3 namenode datanode-1 datanode-2 postgres

echo "      Waiting 30s for brokers and HDFS to initialise..."
sleep 30

# 3. Create Kafka topics + HDFS directories
echo "[3/7] Initialising Kafka topics and HDFS directories..."
docker compose up kafka-init hdfs-init
echo "      Waiting for init containers to complete..."
sleep 20

# 4. Start Schema Registry and Kafka UI
echo "[4/7] Starting Schema Registry and Kafka UI..."
docker compose up -d schema-registry kafka-ui

# 5. Start Spark cluster
echo "[5/7] Starting Spark master and workers..."
docker compose up -d spark-master spark-worker-1 spark-worker-2
sleep 10

# 6. Start Airflow
echo "[6/7] Initialising and starting Airflow..."
docker compose up airflow-init
sleep 10
docker compose up -d airflow-webserver airflow-scheduler

# 7. Summary
echo ""
echo "[7/7] Platform is up! Service URLs:"
echo "  Kafka UI:       http://localhost:8080"
echo "  HDFS NameNode:  http://localhost:9870"
echo "  Spark Master:   http://localhost:8082"
echo "  Airflow:        http://localhost:8083  (admin / admin123)"
echo "  PostgreSQL:     localhost:5432"
echo ""
echo "Next steps:"
echo "  Start producers:  bash scripts/start_producers.sh"
echo "  Start streaming:  bash scripts/start_streaming.sh"
echo "========================================"
