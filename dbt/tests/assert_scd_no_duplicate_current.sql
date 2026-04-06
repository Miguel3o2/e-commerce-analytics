-- tests/assert_scd_no_duplicate_current.sql
-- Singular test: each customer_id and product_id should have
-- at most ONE current SCD Type 2 record (is_current = TRUE)

WITH customer_current_count AS (
    SELECT
        customer_id,
        COUNT(*) AS current_record_count
    FROM {{ source('gold_raw', 'dim_customers') }}
    WHERE is_current = TRUE
    GROUP BY customer_id
    HAVING COUNT(*) > 1
),

product_current_count AS (
    SELECT
        product_id,
        COUNT(*) AS current_record_count
    FROM {{ source('gold_raw', 'dim_products') }}
    WHERE is_current = TRUE
    GROUP BY product_id
    HAVING COUNT(*) > 1
)

SELECT 'dim_customers' AS dimension, customer_id AS entity_id, current_record_count
FROM customer_current_count

UNION ALL

SELECT 'dim_products' AS dimension, product_id AS entity_id, current_record_count
FROM product_current_count

-- Zero rows = test passes
