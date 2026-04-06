-- mart_daily_revenue.sql
-- Daily revenue summary mart — materialized as table, rebuilt daily

{{
  config(
    materialized = 'table',
    schema = 'gold',
    tags = ['mart', 'orders', 'daily']
  )
}}

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
    WHERE is_void = FALSE
),

time_dim AS (
    SELECT * FROM {{ source('gold_raw', 'dim_time') }}
)

SELECT
    dt.event_date,
    dt.year,
    dt.quarter,
    dt.month,
    dt.month_name,
    dt.week_of_year,
    dt.day_name,
    dt.is_weekend,

    -- Volume metrics
    COUNT(DISTINCT o.order_id)          AS total_orders,
    COUNT(*)                            AS total_line_items,
    SUM(o.quantity)                     AS total_units_sold,
    COUNT(DISTINCT o.customer_sk)       AS unique_customers,

    -- Revenue metrics
    SUM(o.gross_revenue)                AS gross_revenue,
    SUM(o.net_revenue)                  AS net_revenue,
    SUM(o.gross_revenue - o.net_revenue) AS total_discounts_given,
    ROUND(AVG(o.net_revenue), 2)        AS avg_order_value,
    ROUND(AVG(o.discount_pct), 2)       AS avg_discount_pct,

    -- Channel breakdown
    SUM(CASE WHEN o.payment_method = 'credit_card'  THEN o.net_revenue ELSE 0 END) AS rev_credit_card,
    SUM(CASE WHEN o.payment_method = 'paypal'        THEN o.net_revenue ELSE 0 END) AS rev_paypal,
    SUM(CASE WHEN o.payment_method = 'apple_pay'     THEN o.net_revenue ELSE 0 END) AS rev_apple_pay,

    -- Geographic breakdown (top markets)
    SUM(CASE WHEN o.delivery_country = 'GB' THEN o.net_revenue ELSE 0 END) AS rev_gb,
    SUM(CASE WHEN o.delivery_country = 'DE' THEN o.net_revenue ELSE 0 END) AS rev_de,
    SUM(CASE WHEN o.delivery_country = 'US' THEN o.net_revenue ELSE 0 END) AS rev_us,
    SUM(CASE WHEN o.delivery_country = 'FR' THEN o.net_revenue ELSE 0 END) AS rev_fr,

    -- Pipeline metadata
    MAX(o.ingested_at)                  AS last_ingested_at

FROM orders o
JOIN time_dim dt ON o.time_sk = dt.time_sk
GROUP BY
    dt.event_date, dt.year, dt.quarter, dt.month,
    dt.month_name, dt.week_of_year, dt.day_name, dt.is_weekend
ORDER BY dt.event_date DESC
