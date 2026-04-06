-- stg_orders.sql
-- Staging view on fact_orders with column aliasing and basic filters

{{
  config(
    materialized = 'view',
    schema = 'staging'
  )
}}

SELECT
    order_item_id,
    order_id,
    customer_sk,
    product_sk,
    time_sk,
    quantity,
    unit_price,
    discount_pct,
    gross_revenue,
    net_revenue,
    order_status,
    payment_method,
    delivery_country,
    event_timestamp,
    kafka_offset,
    kafka_partition,
    ingested_at,
    batch_id,
    -- Derived flags
    CASE WHEN order_status IN ('returned', 'cancelled') THEN TRUE ELSE FALSE END AS is_void,
    CASE WHEN discount_pct > 0 THEN TRUE ELSE FALSE END                          AS has_discount
FROM {{ source('gold_raw', 'fact_orders') }}
-- Exclude records with obviously bad revenue (data quality gate)
WHERE net_revenue >= 0
  AND quantity > 0
  AND unit_price > 0
