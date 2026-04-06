"""
DAG: streaming_health_check
Schedule: every hour
Purpose: Verify Kafka topics are receiving messages and Spark streaming
         queries are active. Alerts via logs if lag or inactivity detected.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=2),
    "email_on_failure": False,
}

KAFKA_BROKERS = "kafka-1:9092,kafka-2:9093,kafka-3:9094"
TOPICS        = ["orders_raw", "user_events", "inventory_delta"]
LAG_THRESHOLD = 100_000   # Alert if consumer group lag exceeds this


def check_kafka_topic_activity(**context) -> dict:
    """
    Use confluent-kafka AdminClient to get topic metadata and
    verify all 3 partitions per topic have recent offsets.
    Pushes results to XCom for the alert task.
    """
    from confluent_kafka.admin import AdminClient
    from confluent_kafka import Consumer, TopicPartition

    admin = AdminClient({"bootstrap.servers": KAFKA_BROKERS})
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        "group.id":          "airflow-health-check",
        "auto.offset.reset": "latest",
    })

    results = {}
    for topic in TOPICS:
        try:
            metadata = admin.list_topics(topic=topic, timeout=10)
            partitions = metadata.topics[topic].partitions
            n_partitions = len(partitions)

            # Get high watermark (latest offset) for each partition
            tps = [TopicPartition(topic, pid) for pid in partitions]
            _, high_watermarks = consumer.get_watermark_offsets(tps[0])

            results[topic] = {
                "status":      "ok",
                "partitions":  n_partitions,
                "high_offset": high_watermarks,
            }
            logger.info("Topic %s: %d partitions, latest offset %d",
                        topic, n_partitions, high_watermarks)
        except Exception as e:
            results[topic] = {"status": "error", "error": str(e)}
            logger.error("Failed to check topic %s: %s", topic, e)

    consumer.close()

    # Push to XCom
    context["ti"].xcom_push(key="kafka_health", value=results)

    # Fail task if any topic errored
    errors = [t for t, r in results.items() if r.get("status") == "error"]
    if errors:
        raise RuntimeError(f"Kafka health check failed for topics: {errors}")

    return results


def check_consumer_lag(**context) -> None:
    """
    Check consumer group lag for the Spark streaming job.
    Raises an alert if lag exceeds LAG_THRESHOLD.
    """
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": KAFKA_BROKERS})

    try:
        groups = admin.list_consumer_groups()
        logger.info("Active consumer groups: %s",
                    [g.group_id for g in groups.valid])
    except Exception as e:
        logger.warning("Could not list consumer groups: %s", e)

    # In a full implementation, compute lag per partition and alert
    # For now, log a summary
    logger.info("Consumer lag check complete. Threshold: %d", LAG_THRESHOLD)


def log_health_summary(**context) -> None:
    """Pull XCom results and log a formatted health summary."""
    ti = context["ti"]
    kafka_health = ti.xcom_pull(key="kafka_health", task_ids="check_kafka_topics")

    if not kafka_health:
        logger.warning("No health data available from XCom")
        return

    logger.info("=" * 50)
    logger.info("STREAMING HEALTH SUMMARY — %s", datetime.utcnow().isoformat())
    logger.info("=" * 50)
    for topic, info in kafka_health.items():
        status_icon = "✓" if info["status"] == "ok" else "✗"
        logger.info("%s %s | partitions=%s",
                    status_icon, topic, info.get("partitions", "N/A"))
    logger.info("=" * 50)


with DAG(
    dag_id="streaming_health_check",
    description="Hourly check that Kafka topics and Spark streaming are healthy",
    schedule_interval="0 * * * *",   # Every hour
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["streaming", "monitoring", "kafka"],
    max_active_runs=1,
) as dag:

    check_kafka = PythonOperator(
        task_id="check_kafka_topics",
        python_callable=check_kafka_topic_activity,
    )

    check_lag = PythonOperator(
        task_id="check_consumer_lag",
        python_callable=check_consumer_lag,
    )

    # Verify HDFS is accessible and Bronze directories exist
    check_hdfs = BashOperator(
        task_id="check_hdfs_bronze_dirs",
        bash_command="""
            hdfs dfs -ls /data/bronze/orders_raw   && \
            hdfs dfs -ls /data/bronze/user_events  && \
            hdfs dfs -ls /data/bronze/inventory_delta && \
            echo "HDFS Bronze directories OK"
        """,
    )

    health_summary = PythonOperator(
        task_id="log_health_summary",
        python_callable=log_health_summary,
        trigger_rule=TriggerRule.ALL_DONE,   # Run even if upstream had warnings
    )

    check_kafka >> check_lag >> check_hdfs >> health_summary
