"""
DAG: scd_expiry_job
Schedule: 02:30 UTC daily (after silver_to_gold completes)
Purpose:  Expire old SCD Type 2 records in dim_customers and dim_products.
          When a new record is inserted for an entity, the previous
          current record needs effective_to set and is_current = FALSE.

This is the companion job to the Silver→Gold loader which only INSERTs
new/changed records. This DAG closes out the superseded rows.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=3),
    "email_on_failure": False,
}

POSTGRES_CONN_ID = "postgres_ecommerce"


def validate_scd_integrity(**context) -> None:
    """
    After expiry, verify no entity has more than one current record.
    Raises if the SCD invariant is violated.
    """
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    dup_customers = hook.get_first("""
        SELECT COUNT(*) FROM (
            SELECT customer_id
            FROM gold.dim_customers
            WHERE is_current = TRUE
            GROUP BY customer_id
            HAVING COUNT(*) > 1
        ) dupes
    """)[0]

    dup_products = hook.get_first("""
        SELECT COUNT(*) FROM (
            SELECT product_id
            FROM gold.dim_products
            WHERE is_current = TRUE
            GROUP BY product_id
            HAVING COUNT(*) > 1
        ) dupes
    """)[0]

    if dup_customers > 0 or dup_products > 0:
        raise ValueError(
            f"SCD integrity violation: "
            f"{dup_customers} customer(s), {dup_products} product(s) "
            f"have multiple current records"
        )

    logger.info(
        "SCD integrity check passed: dim_customers OK, dim_products OK"
    )


def log_scd_stats(**context) -> None:
    """Log a summary of current vs historical records in each dimension."""
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    cust_stats = hook.get_records("""
        SELECT
            is_current,
            COUNT(*)            AS record_count,
            COUNT(DISTINCT customer_id) AS unique_customers
        FROM gold.dim_customers
        GROUP BY is_current
        ORDER BY is_current DESC
    """)

    prod_stats = hook.get_records("""
        SELECT
            is_current,
            COUNT(*)            AS record_count,
            COUNT(DISTINCT product_id) AS unique_products
        FROM gold.dim_products
        GROUP BY is_current
        ORDER BY is_current DESC
    """)

    logger.info("dim_customers SCD stats:")
    for row in cust_stats:
        label = "CURRENT" if row[0] else "HISTORICAL"
        logger.info("  %s: %d records (%d unique customers)", label, row[1], row[2])

    logger.info("dim_products SCD stats:")
    for row in prod_stats:
        label = "CURRENT" if row[0] else "HISTORICAL"
        logger.info("  %s: %d records (%d unique products)", label, row[1], row[2])


with DAG(
    dag_id="scd_expiry_job",
    description="Expire superseded SCD Type 2 records in dim_customers and dim_products",
    schedule_interval="30 2 * * *",   # 02:30 UTC
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["scd", "dimensions", "gold"],
    max_active_runs=1,
) as dag:

    # ── EXPIRE dim_customers ──────────────────────────────────
    expire_customers = PostgresOperator(
        task_id="expire_dim_customers",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql="""
            -- Identify customer_ids that have a newer record (higher customer_sk)
            -- marked as is_current = TRUE. Close the older records.
            WITH latest_records AS (
                SELECT
                    customer_id,
                    MAX(customer_sk)     AS latest_sk,
                    MAX(effective_from)  AS latest_effective_from
                FROM gold.dim_customers
                WHERE is_current = TRUE
                GROUP BY customer_id
                HAVING COUNT(*) > 1   -- Only entities with duplicates
            )
            UPDATE gold.dim_customers old_rec
            SET
                is_current   = FALSE,
                effective_to = lr.latest_effective_from,
                dbt_updated_at = NOW()
            FROM latest_records lr
            WHERE old_rec.customer_id = lr.customer_id
              AND old_rec.customer_sk  < lr.latest_sk   -- Older records only
              AND old_rec.is_current   = TRUE;           -- Only close current ones
        """,
    )

    # ── EXPIRE dim_products ───────────────────────────────────
    expire_products = PostgresOperator(
        task_id="expire_dim_products",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql="""
            WITH latest_records AS (
                SELECT
                    product_id,
                    MAX(product_sk)      AS latest_sk,
                    MAX(effective_from)  AS latest_effective_from
                FROM gold.dim_products
                WHERE is_current = TRUE
                GROUP BY product_id
                HAVING COUNT(*) > 1
            )
            UPDATE gold.dim_products old_rec
            SET
                is_current   = FALSE,
                effective_to = lr.latest_effective_from,
                dbt_updated_at = NOW()
            FROM latest_records lr
            WHERE old_rec.product_id = lr.product_id
              AND old_rec.product_sk  < lr.latest_sk
              AND old_rec.is_current  = TRUE;
        """,
    )

    # ── VALIDATE SCD INVARIANT ────────────────────────────────
    validate_scd = PythonOperator(
        task_id="validate_scd_integrity",
        python_callable=validate_scd_integrity,
    )

    # ── LOG STATS ─────────────────────────────────────────────
    log_stats = PythonOperator(
        task_id="log_scd_stats",
        python_callable=log_scd_stats,
    )

    expire_customers >> expire_products >> validate_scd >> log_stats
