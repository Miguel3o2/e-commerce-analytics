"""
DAG: daily_batch_pipeline
Schedule: 01:00 UTC daily
Purpose:  Full daily batch promotion:
            1. Spark: Bronze → Silver (cleaning)
            2. Spark: Silver → Gold  (star schema + SCD Type 2)
            3. dbt:   run models     (marts + tests)
            4. dbt:   run tests      (30+ data quality assertions)
            5. Notify: log pipeline run metadata to PostgreSQL

XCom is used to pass the processing date and row counts between tasks.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

SPARK_MASTER        = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
SPARK_APPS_PATH     = "/opt/spark-apps"
POSTGRES_CONN_ID    = "postgres_ecommerce"


def get_processing_date(**context) -> str:
    """
    Determine which date to process.
    Uses Airflow logical date (yesterday) for production runs.
    Pushes to XCom so all downstream tasks use the same date.
    """
    # Airflow logical_date is the DAG run date; process the day before
    logical_date = context["logical_date"]
    processing_date = (logical_date - timedelta(days=1)).strftime("%Y-%m-%d")
    logger.info("Processing date determined: %s", processing_date)
    context["ti"].xcom_push(key="processing_date", value=processing_date)
    return processing_date


def check_bronze_data_exists(**context) -> str:
    """
    Branch: verify Bronze Parquet files exist for the processing date
    before triggering Spark jobs. If not, skip to 'no_data_alert'.
    """
    ti = context["ti"]
    processing_date = ti.xcom_pull(key="processing_date", task_ids="get_processing_date")

    import urllib.request
    try:
        url = f"http://namenode:9870/webhdfs/v1/data/bronze/orders_raw/event_date={processing_date}?op=GETFILESTATUS"
        urllib.request.urlopen(url, timeout=10)
        logger.info("Bronze data found for date=%s - proceeding", processing_date)
        return "run_bronze_to_silver"
    except Exception:
        logger.warning("No Bronze data for date=%s - skipping", processing_date)
        return "no_data_alert"


def log_pipeline_start(**context) -> None:
    """Record pipeline run start in PostgreSQL silver.pipeline_runs."""
    ti = context["ti"]
    processing_date = ti.xcom_pull(key="processing_date", task_ids="get_processing_date")
    batch_id = f"batch_{processing_date}_{context['run_id'][:8]}"
    ti.xcom_push(key="batch_id", value=batch_id)

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run("""
        INSERT INTO silver.pipeline_runs
            (dag_id, task_id, batch_id, source_topic, records_read,
             records_written, records_rejected, started_at, status)
        VALUES
            (%(dag_id)s, 'daily_batch_pipeline', %(batch_id)s,
             'all_topics', NULL, NULL, NULL, NOW(), 'running')
    """, parameters={
        "dag_id":   context["dag"].dag_id,
        "batch_id": batch_id,
    })
    logger.info("Pipeline run logged | batch_id=%s", batch_id)


def log_pipeline_complete(**context) -> None:
    """Update pipeline run to success in PostgreSQL."""
    ti = context["ti"]
    batch_id = ti.xcom_pull(key="batch_id", task_ids="log_pipeline_start")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run("""
        UPDATE silver.pipeline_runs
        SET status = 'success', completed_at = NOW()
        WHERE batch_id = %(batch_id)s
    """, parameters={"batch_id": batch_id})
    logger.info("Pipeline marked complete | batch_id=%s", batch_id)


def log_pipeline_failure(**context) -> None:
    """Update pipeline run to failed in PostgreSQL."""
    ti = context["ti"]
    batch_id = ti.xcom_pull(key="batch_id", task_ids="log_pipeline_start")
    error = str(context.get("exception", "Unknown error"))

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run("""
        UPDATE silver.pipeline_runs
        SET status = 'failed', completed_at = NOW(), error_message = %(error)s
        WHERE batch_id = %(batch_id)s
    """, parameters={"batch_id": batch_id, "error": error[:2000]})
    logger.error("Pipeline marked failed | batch_id=%s | error=%s", batch_id, error)


with DAG(
    dag_id="daily_batch_pipeline",
    description="Daily Bronze→Silver→Gold Spark promotion + dbt models and tests",
    schedule_interval="0 1 * * *",   # 01:00 UTC daily
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["batch", "spark", "dbt", "medallion"],
    max_active_runs=1,
    on_failure_callback=log_pipeline_failure,
) as dag:

    # ── STEP 0: Determine processing date ────────────────────
    get_date = PythonOperator(
        task_id="get_processing_date",
        python_callable=get_processing_date,
    )

    # ── STEP 1: Log pipeline start ────────────────────────────
    log_start = PythonOperator(
        task_id="log_pipeline_start",
        python_callable=log_pipeline_start,
    )

    # ── STEP 2: Branch — check Bronze data exists ─────────────
    check_bronze = BranchPythonOperator(
        task_id="check_bronze_data_exists",
        python_callable=check_bronze_data_exists,
    )

    no_data_alert = BashOperator(
        task_id="no_data_alert",
        bash_command="""
            echo "WARNING: No Bronze data found for processing date."
            echo "Pipeline skipped. Check Kafka producers and Spark streaming."
        """,
    )

    # ── STEP 3: Spark — Bronze → Silver ──────────────────────
    run_bronze_to_silver = BashOperator(
        task_id="run_bronze_to_silver",
        bash_command="""
            PROCESSING_DATE="{{ ti.xcom_pull(key='processing_date', task_ids='get_processing_date') }}"
            echo "Running Bronze→Silver for date=${PROCESSING_DATE}"
            spark-submit \
                --master {{ params.spark_master }} \
                --driver-memory 1g \
                --executor-memory 2g \
                --executor-cores 2 \
                --num-executors 2 \
                --packages org.apache.hadoop:hadoop-client:3.3.4 \
                {{ params.apps_path }}/batch/bronze_to_silver.py \
                ${PROCESSING_DATE}
        """,
        params={
            "spark_master": SPARK_MASTER,
            "apps_path":    SPARK_APPS_PATH,
        },
    )

    # ── STEP 4: Spark — Silver → Gold ────────────────────────
    run_silver_to_gold = BashOperator(
        task_id="run_silver_to_gold",
        bash_command="""
            PROCESSING_DATE="{{ ti.xcom_pull(key='processing_date', task_ids='get_processing_date') }}"
            echo "Running Silver→Gold for date=${PROCESSING_DATE}"
            spark-submit \
                --master {{ params.spark_master }} \
                --driver-memory 1g \
                --executor-memory 2g \
                --executor-cores 2 \
                --num-executors 2 \
                --packages org.apache.hadoop:hadoop-client:3.3.4,org.postgresql:postgresql:42.7.3 \
                {{ params.apps_path }}/batch/silver_to_gold.py \
                ${PROCESSING_DATE}
        """,
        params={
            "spark_master": SPARK_MASTER,
            "apps_path":    SPARK_APPS_PATH,
        },
    )

    # ── STEP 5: dbt run — build all mart models ───────────────
    dbt_run = BashOperator(
        task_id="dbt_run_models",
        bash_command="""
            cd /opt/airflow/scripts/dbt
            dbt run \
                --profiles-dir . \
                --project-dir . \
                --target prod \
                --select staging+ \
                --vars '{"run_date": "{{ ti.xcom_pull(key=\"processing_date\", task_ids=\"get_processing_date\") }}"}'
        """,
    )

    # ── STEP 6: dbt test — all 30+ quality tests ─────────────
    dbt_test = BashOperator(
        task_id="dbt_run_tests",
        bash_command="""
            cd /opt/airflow/scripts/dbt
            dbt test \
                --profiles-dir . \
                --project-dir . \
                --target prod \
                --select staging+ \
                --store-failures
        """,
    )

    # ── STEP 7: Validate Gold row counts ─────────────────────
    validate_gold = PostgresOperator(
        task_id="validate_gold_row_counts",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql="""
            DO $$
            DECLARE
                order_count INTEGER;
                event_count INTEGER;
            BEGIN
                SELECT COUNT(*) INTO order_count
                FROM gold.fact_orders
                WHERE batch_id = 'batch_{{ ti.xcom_pull(key="processing_date",
                                          task_ids="get_processing_date") }}';

                SELECT COUNT(*) INTO event_count
                FROM gold.fact_user_events
                WHERE DATE(ingested_at) = CURRENT_DATE;

                RAISE NOTICE 'Gold validation: fact_orders=%  fact_user_events=%',
                    order_count, event_count;

                IF order_count = 0 THEN
                    RAISE EXCEPTION 'Gold validation failed: zero rows in fact_orders for this batch';
                END IF;
            END $$;
        """,
    )

    # ── STEP 8: Log pipeline complete ────────────────────────
    log_complete = PythonOperator(
        task_id="log_pipeline_complete",
        python_callable=log_pipeline_complete,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── DEPENDENCY GRAPH ──────────────────────────────────────
    get_date >> log_start >> check_bronze
    check_bronze >> no_data_alert
    check_bronze >> run_bronze_to_silver
    run_bronze_to_silver >> run_silver_to_gold
    run_silver_to_gold >> dbt_run
    dbt_run >> dbt_test
    dbt_test >> validate_gold
    validate_gold >> log_complete
