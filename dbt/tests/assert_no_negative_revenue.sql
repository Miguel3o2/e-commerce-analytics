
SELECT
    order_item_id,
    net_revenue,
    discount_pct
FROM {{ ref('stg_orders') }}
WHERE net_revenue < 0

