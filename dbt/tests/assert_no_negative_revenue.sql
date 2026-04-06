-- tests/assert_no_negative_revenue.sql
-- Singular test: no order item should have negative net revenue
-- This catches cases where discount > 100% slipped through

SELECT
    order_item_id,
    net_revenue,
    discount_pct
FROM {{ ref('stg_orders') }}
WHERE net_revenue < 0

-- Zero rows = test passes
