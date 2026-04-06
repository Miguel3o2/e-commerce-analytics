# Real-Time E-Commerce Analytics Platform

A production-grade distributed data engineering platform built with Apache Kafka, Apache Spark, Apache Hadoop (HDFS), Apache Airflow, dbt, and PostgreSQL — all running locally via Docker Compose. Implements Medallion Architecture (Bronze/Silver/Gold), SCD Type 2 on dimensions, incremental loading, Spark Structured Streaming, and 31 automated data quality tests.

> **Verified working on:** Windows 11 with Docker Desktop (WSL2 backend), April 2026.

---

## What It Actually Does

Three Python producers simulate a live e-commerce platform, pushing events into Kafka at 65+ messages per second across three topics. Spark Structured Streaming consumes all three simultaneously, validates schemas, deduplicates using watermarking, and writes Snappy-compressed Parquet to Hadoop HDFS every 5 minutes. Daily Spark batch jobs promote data through Bronze → Silver → Gold. Three Airflow DAGs orchestrate everything on a schedule. dbt builds analytical mart models and enforces 31 data quality tests.

**Verified results from a real run:**
- 11,312+ messages in `orders_raw` within the first session
- 4,200 order line items and 22,663 user events processed through the full pipeline in one batch
- 981 customer dimension records with SCD Type 2 history maintained correctly
- 31/31 dbt data quality tests passing — zero failures

---

## Architecture

```
[Orders Producer]   [User Events Producer]   [Inventory Producer]
  10 events/s           50 events/s             5 events/s
       │                     │                       │
       └─────────────────────┼───────────────────────┘
                             ▼
              ┌──────────────────────────┐
              │      Apache Kafka        │
              │  3 brokers · RF=3        │
              │  orders_raw              │
              │  user_events             │
              │  inventory_delta         │
              │  + 3 DLQ topics          │
              └─────────────┬────────────┘
                            │ Spark Structured Streaming
                            │ 5-min micro-batches
                            ▼
              ┌──────────────────────────┐
              │   Apache Hadoop HDFS     │
              │   Medallion Architecture │
              │                          │
              │  Bronze  raw Parquet     │
              │  Silver  cleaned Parquet │
              │  Gold    star schema     │
              └─────────────┬────────────┘
                            │ JDBC (PostgreSQL driver)
                            ▼
              ┌──────────────────────────┐
              │      PostgreSQL          │
              │  fact_orders             │
              │  fact_user_events        │
              │  dim_customers (SCD2)    │
              │  dim_products  (SCD2)    │
              │  dim_time                │
              │  mart_daily_revenue      │
              └─────────────┬────────────┘
                            │
              ┌─────────────┴────────────┐
              │     Apache Airflow       │
              │  streaming_health_check  │  hourly
              │  daily_batch_pipeline    │  01:00 UTC
              │  scd_expiry_job          │  02:30 UTC
              └──────────────────────────┘
```

---

## Project Structure

```
ecommerce-platform/
├── docker-compose.yml
├── .env.example
├── config/
│   └── hadoop/
│       ├── core-site.xml          # fs.defaultFS = hdfs://namenode:9000
│       ├── hdfs-site.xml          # replication, paths, WebHDFS
│       └── workers
├── kafka/
│   └── producers/
│       ├── base_producer.py       # Shared base class, delivery callbacks
│       ├── orders_producer.py     # Checkout + payment events
│       ├── user_events_producer.py
│       ├── inventory_producer.py
│       └── requirements.txt
├── spark/
│   ├── streaming/
│   │   └── bronze_streaming.py   # Kafka → HDFS Bronze
│   └── batch/
│       ├── bronze_to_silver.py   # Cleaning + validation
│       └── silver_to_gold.py     # Star schema + SCD Type 2
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── schema.yml         # Sources + 15+ column tests
│   │   │   └── stg_orders.sql
│   │   └── marts/
│   │       └── mart_daily_revenue.sql
│   ├── tests/
│   │   ├── assert_no_negative_revenue.sql
│   │   └── assert_scd_no_duplicate_current.sql
│   └── macros/
│       └── helpers.sql
├── airflow/
│   └── dags/
│       ├── dag_streaming_health_check.py
│       ├── dag_daily_batch_pipeline.py
│       └── dag_scd_expiry.py
├── postgres/
│   └── init/
│       └── 01_init.sql            # Full Gold schema, indexes, views
└── scripts/
    ├── start.sh
    ├── start_producers.sh
    └── start_streaming.sh
```

---

## Prerequisites

- Docker Desktop with **at least 10GB RAM allocated** to Docker (Settings → Resources)
- Docker Compose v2
- Python 3.11 or 3.12 (**not 3.13 or 3.14** — dbt is incompatible with Python 3.14)
- Git + Bash (Git Bash on Windows works fine)

---

## Quick Start

### 1. Clone and configure

```bash
git clone https://github.com/YOUR_USERNAME/ecommerce-platform.git
cd ecommerce-platform
cp .env.example .env
```

Defaults in `.env` work for local development. No changes needed unless you want custom passwords.

### 2. Create the Hadoop config files

These are required — without them the NameNode fails to start because it can't read `fs.defaultFS`.

**On Windows (PowerShell):**
```powershell
New-Item -ItemType Directory -Path "config\hadoop" -Force

# core-site.xml
@"
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://namenode:9000</value>
  </property>
  <property>
    <name>hadoop.tmp.dir</name>
    <value>/opt/hadoop/data</value>
  </property>
  <property>
    <name>hadoop.http.staticuser.user</name>
    <value>root</value>
  </property>
</configuration>
"@ | Out-File -FilePath "config\hadoop\core-site.xml" -Encoding utf8

# hdfs-site.xml
@"
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>2</value>
  </property>
  <property>
    <name>dfs.namenode.name.dir</name>
    <value>/opt/hadoop/data/namenode</value>
  </property>
  <property>
    <name>dfs.datanode.data.dir</name>
    <value>/opt/hadoop/data/datanode</value>
  </property>
  <property>
    <name>dfs.namenode.datanode.registration.ip-hostname-check</name>
    <value>false</value>
  </property>
  <property>
    <name>dfs.permissions.enabled</name>
    <value>false</value>
  </property>
  <property>
    <name>dfs.webhdfs.enabled</name>
    <value>true</value>
  </property>
  <property>
    <name>dfs.namenode.http-address</name>
    <value>namenode:9870</value>
  </property>
</configuration>
"@ | Out-File -FilePath "config\hadoop\hdfs-site.xml" -Encoding utf8

"localhost" | Out-File -FilePath "config\hadoop\workers" -Encoding utf8
```

**On Mac/Linux:**
```bash
mkdir -p config/hadoop
cat > config/hadoop/core-site.xml << 'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://namenode:9000</value>
  </property>
  <property>
    <name>hadoop.tmp.dir</name>
    <value>/opt/hadoop/data</value>
  </property>
  <property>
    <name>hadoop.http.staticuser.user</name>
    <value>root</value>
  </property>
</configuration>
EOF
# (repeat similarly for hdfs-site.xml — see Windows version above for content)
```

### 3. Start the platform

```bash
docker compose up -d zookeeper kafka-1 kafka-2 kafka-3 namenode datanode-1 datanode-2 postgres
sleep 30

docker compose up kafka-init hdfs-init
sleep 15

docker compose up -d schema-registry kafka-ui
docker compose up -d spark-master spark-worker-1 spark-worker-2
sleep 10

docker compose up airflow-init
sleep 10
docker compose up -d airflow-webserver airflow-scheduler
```

Or just run `bash scripts/start.sh` which does all of this in order.

### 4. Create the Airflow PostgreSQL connection

```bash
docker exec airflow-webserver airflow connections add postgres_ecommerce \
  --conn-type postgres \
  --conn-host postgres \
  --conn-login platform_user \
  --conn-password platform_pass_2024 \
  --conn-schema ecommerce_analytics \
  --conn-port 5432
```

### 5. Fix HDFS permissions for Spark

```bash
docker exec namenode hdfs dfs -chmod -R 777 /data
docker exec namenode hdfs dfs -chmod -R 777 /checkpoints
```

### 6. Install producer dependencies and start producers

```bash
pip install confluent-kafka faker python-dotenv

# Set bootstrap servers
export KAFKA_BOOTSTRAP_SERVERS="localhost:29092,localhost:29093,localhost:29094"

# Run in 3 separate terminals:
cd kafka/producers && python orders_producer.py
cd kafka/producers && python user_events_producer.py
cd kafka/producers && python inventory_producer.py
```

**On Windows (PowerShell):**
```powershell
$env:KAFKA_BOOTSTRAP_SERVERS="localhost:29092,localhost:29093,localhost:29094"
```

### 7. Submit the Spark streaming job

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master "local[2]" \
  --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  /opt/spark-apps/streaming/bronze_streaming.py
```

Wait 5 minutes, then verify Bronze is receiving data:

```bash
docker exec namenode hdfs dfs -ls -R /data/bronze/orders_raw
```

You should see `part-*.snappy.parquet` files with real sizes.

### 8. Run the batch pipeline manually

```bash
# Get PostgreSQL IP (needed because Spark runs inside the container)
docker inspect postgres --format "{{json .NetworkSettings.Networks}}"
# Note the IPAddress value

# Patch the IP into silver_to_gold.py
docker exec spark-master bash -c "sed -i 's|postgresql://postgres:5432|postgresql://POSTGRES_IP:5432|g' /opt/spark-apps/batch/silver_to_gold.py"

# Download the PostgreSQL JDBC driver
docker exec --user root spark-master bash -c \
  "curl -L -o /opt/spark/jars/postgresql-42.7.3.jar \
  https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar"

# Bronze → Silver
docker exec spark-master /opt/spark/bin/spark-submit \
  --master "local[2]" \
  --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  /opt/spark-apps/batch/bronze_to_silver.py $(date +%Y-%m-%d)

# Silver → Gold
docker exec spark-master /opt/spark/bin/spark-submit \
  --master "local[2]" \
  --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --jars /opt/spark/jars/postgresql-42.7.3.jar \
  /opt/spark-apps/batch/silver_to_gold.py $(date +%Y-%m-%d)
```

### 9. Run dbt models and tests

```bash
# Install dbt inside Airflow container (Python 3.11, compatible)
docker exec --user root airflow-webserver bash -c \
  "/usr/local/bin/pip install psycopg2-binary==2.9.9 && \
   /usr/local/bin/pip install dbt-postgres==1.8.0 --ignore-installed --no-deps && \
   /usr/local/bin/pip install dbt-core==1.8.0 dbt-adapters dbt-common agate --ignore-installed"

# Copy the dbt project into the container
docker cp dbt airflow-webserver:/opt/dbt

# Run models then tests
docker exec --user root airflow-webserver bash -c \
  "cd /opt/dbt && dbt run --profiles-dir /opt/dbt --project-dir /opt/dbt"

docker exec --user root airflow-webserver bash -c \
  "cd /opt/dbt && dbt test --profiles-dir /opt/dbt --project-dir /opt/dbt"
```

Expected output: `Done. PASS=31 WARN=0 ERROR=0 SKIP=0 TOTAL=31`

### 10. Enable Airflow DAGs

Go to http://localhost:8083 (admin / admin123) and toggle on:
- `streaming_health_check` — runs hourly
- `daily_batch_pipeline` — runs at 01:00 UTC
- `scd_expiry_job` — runs at 02:30 UTC

---

## Service URLs

| Service        | URL                      | Credentials                          |
|---------------|--------------------------|--------------------------------------|
| Kafka UI       | http://localhost:8080    | —                                    |
| HDFS NameNode  | http://localhost:9870    | —                                    |
| Spark Master   | http://localhost:8082    | —                                    |
| Airflow        | http://localhost:8083    | admin / admin123                     |
| PostgreSQL     | localhost:5432           | platform_user / platform_pass_2024   |

---

## Verify Everything Is Working

```bash
# Check all containers are running
docker compose ps

# Check Kafka has messages
docker exec kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
  --bootstrap-server kafka-1:9092 --topic orders_raw

# Check HDFS Bronze has Parquet files
docker exec namenode hdfs dfs -ls -R /data/bronze/orders_raw

# Check Gold layer row counts
docker exec postgres psql -U platform_user -d ecommerce_analytics -c \
  "SELECT COUNT(*) FROM gold.fact_orders;
   SELECT COUNT(*) FROM gold.dim_customers WHERE is_current=true;"

# Check daily revenue mart
docker exec postgres psql -U platform_user -d ecommerce_analytics -c \
  "SELECT event_date, total_orders, net_revenue FROM gold.mart_daily_revenue LIMIT 5;"
```

---

## Known Issues and Fixes

This section documents every non-obvious problem encountered during setup and how it was resolved — useful if you're running this yourself.

### 1. Docker TLS handshake timeout on image pulls

**Symptom:** `net/http: TLS handshake timeout` when pulling images, even though Docker Hub loads fine in a browser.

**Cause:** MTU mismatch between Docker's virtual network (default MTU 1500) and the host Wi-Fi network (common on university/corporate networks). TCP connects but TLS packets exceed the MTU and get dropped.

**Fix:** Docker Desktop → Settings → Docker Engine → add `"mtu": 1400` and `"dns": ["8.8.8.8", "1.1.1.1"]` to the JSON, then Apply & Restart.

```json
{
  "mtu": 1400,
  "dns": ["8.8.8.8", "1.1.1.1"],
  "builder": {
    "gc": { "defaultKeepStorage": "20GB", "enabled": true }
  },
  "experimental": false
}
```

---

### 2. HDFS NameNode fails with `file:/// has no authority`

**Symptom:**
```
java.lang.IllegalArgumentException: Invalid URI for NameNode address (check fs.defaultFS): file:/// has no authority.
```

**Cause:** The `apache/hadoop:3.3.6` image does not support the `CORE_CONF_fs_defaultFS` environment variable convention. It needs actual XML config files mounted in.

**Fix:** Create `config/hadoop/core-site.xml` and `config/hadoop/hdfs-site.xml` with proper `<name>` tags (not `<n>`) and mount them into both the namenode and datanode containers via `volumes`. See the Quick Start section above for the exact file contents.

**Important:** On Windows, the XML tags `<name>` can appear stripped to `<n>` if you copy from certain sources. Verify using:
```powershell
Get-Content config\hadoop\core-site.xml | Select-String "name"
# Should show: <name>fs.defaultFS</name>
```

---

### 3. `bitnami/spark:3.5.1` image not found

**Symptom:** `Error response from daemon: docker.io/bitnami/spark:3.5.1: not found`

**Cause:** Bitnami deprecated versioned Docker Hub tags in September 2025. Only `latest` and Bitnami Secure Images remain on Docker Hub.

**Fix:** Switch to the official Apache Spark image and update the entrypoint commands:
```yaml
image: apache/spark:3.5.5
```

For the master:
```yaml
command: ["/opt/spark/bin/spark-class", "org.apache.spark.deploy.master.Master"]
```

For workers, set environment variable:
```yaml
environment:
  SPARK_NO_DAEMONIZE: "true"
  SPARK_MASTER: spark://spark-master:7077
  SPARK_WORKER_MEMORY: 2G
  SPARK_WORKER_CORES: 2
```

---

### 4. Spark Structured Streaming ClassCastException on workers

**Symptom:**
```
java.lang.ClassCastException: cannot assign instance of scala.collection.immutable.List$SerializationProxy
to field org.apache.spark.sql.execution.datasources.v2.DataSourceRDDPartition.inputPartitions
```

**Cause:** JAR version mismatch between the Kafka connector downloaded via `--packages` on the driver and the JARs available on the workers. When tasks are serialized and sent to workers, the deserialization fails.

**Fix:** Run the streaming job in local mode (`--master "local[2]"`) rather than on the Spark cluster. For development this is identical in behaviour — all processing happens on the master node without cross-network serialization.

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master "local[2]" \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  ...
```

Also: pre-download JARs directly into `/opt/spark/jars/` rather than using `--packages` to avoid Ivy cache permission errors.

---

### 5. Spark timestamp parsing silently drops all rows

**Symptom:** Bronze layer only writes `_spark_metadata` files (2 bytes each). No actual Parquet data. No errors in the logs.

**Cause:** The timestamp format string `"yyyy-MM-dd'T'HH:mm:ssXXX"` doesn't match the producer output which includes microseconds: `2026-04-05T06:23:34.844577+00:00`. All rows fail timestamp parsing and get filtered out by `.filter(F.col("event_ts").isNotNull())`.

**Fix:** Update the format string to include microseconds:
```python
F.to_timestamp(F.col("event_timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX")
```

Also clear the checkpoint before restarting or old offsets will be replayed as empty batches:
```bash
docker exec namenode hdfs dfs -rm -r /checkpoints/streaming
docker exec namenode hdfs dfs -mkdir -p /checkpoints/streaming
docker exec namenode hdfs dfs -chmod 777 /checkpoints/streaming
```

---

### 6. HDFS permission denied for Spark user

**Symptom:**
```
org.apache.hadoop.security.AccessControlException: Permission denied: user=spark, access=WRITE,
inode="/checkpoints/streaming":root:supergroup:drwxr-xr-x
```

**Cause:** HDFS directories were created by root but Spark runs as the `spark` user.

**Fix:**
```bash
docker exec namenode hdfs dfs -chmod -R 777 /data
docker exec namenode hdfs dfs -chmod -R 777 /checkpoints
```

---

### 7. `org.postgresql.Driver` ClassNotFoundException

**Symptom:** Silver → Gold job fails trying to write to PostgreSQL via JDBC.

**Fix:** Download the PostgreSQL JDBC driver and pass it explicitly:
```bash
docker exec --user root spark-master bash -c \
  "curl -L -o /opt/spark/jars/postgresql-42.7.3.jar \
  https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar"

# Then submit with:
spark-submit --jars /opt/spark/jars/postgresql-42.7.3.jar ...
```

---

### 8. `UnknownHostException: postgres` from Spark

**Symptom:** Spark can't resolve the hostname `postgres` when connecting via JDBC, even though other containers can.

**Cause:** When Spark runs in local mode inside spark-master, it uses the container's hostname resolution. The `postgres` hostname resolves fine within the Docker network, but the JDBC URL needs the actual IP because Spark's local mode doesn't always honour Docker DNS for JDBC connections.

**Fix:** Get the PostgreSQL container IP and patch it into the script:
```bash
docker inspect postgres --format "{{json .NetworkSettings.Networks}}"
# Find the IPAddress value, e.g. 172.22.0.3

docker exec spark-master bash -c \
  "sed -i 's|postgresql://postgres:5432|postgresql://172.22.0.3:5432|g' \
  /opt/spark-apps/batch/silver_to_gold.py"
```

---

### 9. dbt incompatible with Python 3.14

**Symptom:**
```
mashumaro.exceptions.UnserializableField: Field "schema" of type Optional[str] in JSONObjectSchema is not serializable
```

**Cause:** dbt currently supports Python 3.8–3.12 only. Python 3.14 breaks the `mashumaro` serialization library that dbt depends on.

**Fix:** Run dbt inside the Airflow container which uses Python 3.11:
```bash
docker exec --user root airflow-webserver bash -c \
  "/usr/local/bin/pip install psycopg2-binary==2.9.9 && \
   /usr/local/bin/pip install dbt-postgres==1.8.0 --ignore-installed --no-deps && \
   /usr/local/bin/pip install dbt-core==1.8.0 dbt-adapters dbt-common agate --ignore-installed"

docker cp dbt airflow-webserver:/opt/dbt
docker exec --user root airflow-webserver bash -c \
  "cd /opt/dbt && dbt run --profiles-dir /opt/dbt --project-dir /opt/dbt"
```

---

### 10. Airflow DAG fails: `conn_id 'postgres_ecommerce' isn't defined`

**Fix:** Create the connection via CLI before triggering the DAG:
```bash
docker exec airflow-webserver airflow connections add postgres_ecommerce \
  --conn-type postgres \
  --conn-host postgres \
  --conn-login platform_user \
  --conn-password platform_pass_2024 \
  --conn-schema ecommerce_analytics \
  --conn-port 5432
```

---

### 11. Airflow `check_bronze_data_exists` fails: `Permission denied: 'hdfs'`

**Cause:** The Airflow container doesn't have the `hdfs` CLI command available, so the `subprocess.run(["hdfs", ...])` call fails immediately.

**Fix:** Replace the subprocess check with an HTTP call to the HDFS WebHDFS REST API (port 9870), which is available from any container on the network:
```python
import urllib.request
try:
    url = f"http://namenode:9870/webhdfs/v1/data/bronze/orders_raw/event_date={processing_date}?op=GETFILESTATUS"
    urllib.request.urlopen(url, timeout=10)
    return "run_bronze_to_silver"
except Exception:
    return "no_data_alert"
```

---

### 12. Daily batch DAG routes to `no_data_alert` on first manual run

**Cause:** The DAG processes `logical_date - 1 day`. When triggered manually on the same day that data was ingested, it looks for yesterday's HDFS partition which doesn't exist yet — data landed today.

**Fix for first run:** Trigger the DAG with a config override, or run the batch scripts manually passing today's date as an argument:
```bash
docker exec spark-master /opt/spark/bin/spark-submit ... /opt/spark-apps/batch/bronze_to_silver.py 2026-04-06
```

The DAG will work correctly on subsequent days when triggered automatically by the schedule.

---

## Data Quality Tests (31 passing)

| Category             | Tests                                                                   |
|---------------------|-------------------------------------------------------------------------|
| Uniqueness          | order_item_id, event_id, movement_id, customer_sk, product_sk, time_sk |
| Not null            | All primary and foreign keys, net_revenue, quantity, event_timestamp    |
| Accepted values     | order_status (6), payment_method (6), device_type (3), is_current (2)  |
| Referential integrity | fact_orders → dim_customers, fact_orders → dim_products              |
| Business rules      | No negative revenue, discount 0–100%, quantity > 0                     |
| SCD invariant       | No customer_id or product_id has more than one is_current = TRUE record |
| Custom SQL          | assert_no_negative_revenue, assert_scd_no_duplicate_current            |

---

## Key Engineering Concepts

| Concept | Where It's Implemented |
|---------|----------------------|
| Medallion Architecture | HDFS Bronze (raw) → Silver (cleaned) → PostgreSQL Gold (star schema) |
| SCD Type 2 | `dim_customers`, `dim_products` with `effective_from`, `effective_to`, `is_current` |
| Incremental loading | Spark batch reads only new HDFS partitions by `event_date` argument |
| Stream processing | Spark Structured Streaming, 5-min micro-batches, 3 topics in parallel |
| Watermark deduplication | 10-minute watermark window in Spark Streaming; `dropDuplicates` in batch |
| Distributed storage | Hadoop HDFS, 1 NameNode + 2 DataNodes, replication factor 2 |
| Distributed compute | Spark cluster: 1 master + 2 workers, 2 cores / 2GB each |
| Message queuing | Kafka 3-broker cluster, 3 partitions/topic, replication factor 3, min.insync.replicas 2 |
| Orchestration | Airflow 3 DAGs, XCom data passing, BranchPythonOperator, pipeline run logging |
| Data quality | 31 dbt tests: schema, business rules, referential integrity, custom SQL |
| Observability | Pipeline runs logged to `silver.pipeline_runs`, Kafka UI, Spark UI, HDFS UI, Airflow UI |

---

## Stack Versions (tested)

| Component        | Version   |
|-----------------|-----------|
| Apache Kafka    | 7.6.1 (Confluent) |
| Apache Spark    | 3.5.5 (apache/spark) |
| Apache Hadoop   | 3.3.6 (apache/hadoop) |
| Apache Airflow  | 2.9.1     |
| dbt-postgres    | 1.8.0     |
| PostgreSQL      | 16        |
| Python (producers) | 3.11+ |
| Docker Compose  | v2        |
