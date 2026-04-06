-- ============================================================
-- PostgreSQL Initialisation Script
-- Creates: airflow metadata DB + analytical gold layer schema
-- ============================================================

-- Create the Airflow metadata database
CREATE DATABASE airflow_metadata;

-- Switch to the analytical database (ecommerce_analytics)
\c ecommerce_analytics;

-- ─────────────────────────────────────────
-- SCHEMAS
-- ─────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS staging;

-- ─────────────────────────────────────────
-- GOLD LAYER — DIMENSION TABLES
-- ─────────────────────────────────────────

-- dim_customers with SCD Type 2
CREATE TABLE IF NOT EXISTS gold.dim_customers (
    customer_sk         SERIAL PRIMARY KEY,
    customer_id         VARCHAR(50)     NOT NULL,
    email               VARCHAR(255),
    full_name           VARCHAR(255),
    country             VARCHAR(100),
    city                VARCHAR(100),
    segment             VARCHAR(50),    -- B2C, B2B, Premium
    -- SCD Type 2 columns
    effective_from      TIMESTAMP       NOT NULL,
    effective_to        TIMESTAMP,      -- NULL = current record
    is_current          BOOLEAN         NOT NULL DEFAULT TRUE,
    -- Audit
    dbt_updated_at      TIMESTAMP       DEFAULT NOW()
);

CREATE INDEX idx_dim_customers_id ON gold.dim_customers(customer_id);
CREATE INDEX idx_dim_customers_current ON gold.dim_customers(customer_id, is_current);

-- dim_products with SCD Type 2
CREATE TABLE IF NOT EXISTS gold.dim_products (
    product_sk          SERIAL PRIMARY KEY,
    product_id          VARCHAR(50)     NOT NULL,
    product_name        VARCHAR(500),
    category            VARCHAR(100),
    sub_category        VARCHAR(100),
    brand               VARCHAR(100),
    unit_price          NUMERIC(12, 2),
    -- SCD Type 2 columns
    effective_from      TIMESTAMP       NOT NULL,
    effective_to        TIMESTAMP,
    is_current          BOOLEAN         NOT NULL DEFAULT TRUE,
    dbt_updated_at      TIMESTAMP       DEFAULT NOW()
);

CREATE INDEX idx_dim_products_id ON gold.dim_products(product_id);
CREATE INDEX idx_dim_products_current ON gold.dim_products(product_id, is_current);

-- dim_time (pre-populated date spine)
CREATE TABLE IF NOT EXISTS gold.dim_time (
    time_sk             SERIAL PRIMARY KEY,
    event_date          DATE            NOT NULL UNIQUE,
    year                SMALLINT,
    quarter             SMALLINT,
    month               SMALLINT,
    month_name          VARCHAR(20),
    week_of_year        SMALLINT,
    day_of_month        SMALLINT,
    day_of_week         SMALLINT,
    day_name            VARCHAR(20),
    is_weekend          BOOLEAN,
    is_uk_holiday       BOOLEAN         DEFAULT FALSE
);

-- Populate dim_time for 2024–2027
INSERT INTO gold.dim_time (
    event_date, year, quarter, month, month_name,
    week_of_year, day_of_month, day_of_week, day_name, is_weekend
)
SELECT
    d::DATE,
    EXTRACT(YEAR FROM d)::SMALLINT,
    EXTRACT(QUARTER FROM d)::SMALLINT,
    EXTRACT(MONTH FROM d)::SMALLINT,
    TO_CHAR(d, 'Month'),
    EXTRACT(WEEK FROM d)::SMALLINT,
    EXTRACT(DAY FROM d)::SMALLINT,
    EXTRACT(DOW FROM d)::SMALLINT,
    TO_CHAR(d, 'Day'),
    EXTRACT(DOW FROM d) IN (0, 6)
FROM generate_series('2024-01-01'::DATE, '2027-12-31'::DATE, '1 day') AS d
ON CONFLICT (event_date) DO NOTHING;

-- ─────────────────────────────────────────
-- GOLD LAYER — FACT TABLES
-- ─────────────────────────────────────────

CREATE TABLE IF NOT EXISTS gold.fact_orders (
    order_sk            SERIAL PRIMARY KEY,
    -- Natural keys (for dedup / idempotency)
    order_id            VARCHAR(50)     NOT NULL,
    order_item_id       VARCHAR(50)     NOT NULL UNIQUE,
    -- Foreign keys to dimensions
    customer_sk         INTEGER         REFERENCES gold.dim_customers(customer_sk),
    product_sk          INTEGER         REFERENCES gold.dim_products(product_sk),
    time_sk             INTEGER         REFERENCES gold.dim_time(time_sk),
    -- Measures
    quantity            INTEGER,
    unit_price          NUMERIC(12, 2),
    discount_pct        NUMERIC(5, 2)   DEFAULT 0,
    gross_revenue       NUMERIC(14, 2),
    net_revenue         NUMERIC(14, 2),
    -- Status & metadata
    order_status        VARCHAR(50),    -- placed, confirmed, shipped, delivered, returned, cancelled
    payment_method      VARCHAR(50),
    delivery_country    VARCHAR(100),
    event_timestamp     TIMESTAMP       NOT NULL,
    -- Pipeline audit
    kafka_offset        BIGINT,
    kafka_partition     SMALLINT,
    ingested_at         TIMESTAMP       DEFAULT NOW(),
    batch_id            VARCHAR(50)
);

CREATE INDEX idx_fact_orders_order_id ON gold.fact_orders(order_id);
CREATE INDEX idx_fact_orders_customer ON gold.fact_orders(customer_sk);
CREATE INDEX idx_fact_orders_product ON gold.fact_orders(product_sk);
CREATE INDEX idx_fact_orders_time ON gold.fact_orders(time_sk);
CREATE INDEX idx_fact_orders_status ON gold.fact_orders(order_status);
CREATE INDEX idx_fact_orders_ts ON gold.fact_orders(event_timestamp);

-- fact_user_events (high-volume clickstream)
CREATE TABLE IF NOT EXISTS gold.fact_user_events (
    event_sk            SERIAL PRIMARY KEY,
    event_id            VARCHAR(50)     NOT NULL UNIQUE,
    customer_sk         INTEGER         REFERENCES gold.dim_customers(customer_sk),
    product_sk          INTEGER         REFERENCES gold.dim_products(product_sk),
    time_sk             INTEGER         REFERENCES gold.dim_time(time_sk),
    event_type          VARCHAR(50),    -- page_view, add_to_cart, remove_from_cart, wishlist, search
    session_id          VARCHAR(100),
    device_type         VARCHAR(50),    -- mobile, desktop, tablet
    page_url            TEXT,
    referrer            TEXT,
    event_timestamp     TIMESTAMP       NOT NULL,
    kafka_offset        BIGINT,
    ingested_at         TIMESTAMP       DEFAULT NOW()
);

CREATE INDEX idx_fact_user_events_customer ON gold.fact_user_events(customer_sk);
CREATE INDEX idx_fact_user_events_type ON gold.fact_user_events(event_type);
CREATE INDEX idx_fact_user_events_session ON gold.fact_user_events(session_id);
CREATE INDEX idx_fact_user_events_ts ON gold.fact_user_events(event_timestamp);

-- fact_inventory_movements
CREATE TABLE IF NOT EXISTS gold.fact_inventory_movements (
    movement_sk         SERIAL PRIMARY KEY,
    movement_id         VARCHAR(50)     NOT NULL UNIQUE,
    product_sk          INTEGER         REFERENCES gold.dim_products(product_sk),
    time_sk             INTEGER         REFERENCES gold.dim_time(time_sk),
    movement_type       VARCHAR(50),    -- restock, sale, adjustment, return
    quantity_delta      INTEGER,        -- positive = stock in, negative = stock out
    stock_after         INTEGER,
    warehouse_id        VARCHAR(50),
    event_timestamp     TIMESTAMP       NOT NULL,
    kafka_offset        BIGINT,
    ingested_at         TIMESTAMP       DEFAULT NOW()
);

-- ─────────────────────────────────────────
-- SILVER METADATA TABLE (pipeline tracking)
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS silver.pipeline_runs (
    run_id              SERIAL PRIMARY KEY,
    dag_id              VARCHAR(100),
    task_id             VARCHAR(100),
    batch_id            VARCHAR(50),
    source_topic        VARCHAR(100),
    records_read        INTEGER,
    records_written     INTEGER,
    records_rejected    INTEGER,
    started_at          TIMESTAMP,
    completed_at        TIMESTAMP,
    status              VARCHAR(20),    -- running, success, failed
    error_message       TEXT
);

-- ─────────────────────────────────────────
-- USEFUL ANALYTICAL VIEWS
-- ─────────────────────────────────────────

-- Daily revenue summary
CREATE OR REPLACE VIEW gold.v_daily_revenue AS
SELECT
    dt.event_date,
    dt.year,
    dt.month_name,
    COUNT(DISTINCT fo.order_id)         AS total_orders,
    COUNT(*)                            AS total_items,
    SUM(fo.gross_revenue)               AS gross_revenue,
    SUM(fo.net_revenue)                 AS net_revenue,
    ROUND(AVG(fo.net_revenue), 2)       AS avg_order_value,
    COUNT(DISTINCT fo.customer_sk)      AS unique_customers
FROM gold.fact_orders fo
JOIN gold.dim_time dt ON fo.time_sk = dt.time_sk
WHERE fo.order_status NOT IN ('cancelled', 'returned')
GROUP BY dt.event_date, dt.year, dt.month_name
ORDER BY dt.event_date DESC;

-- Product performance view
CREATE OR REPLACE VIEW gold.v_product_performance AS
SELECT
    dp.product_id,
    dp.product_name,
    dp.category,
    dp.brand,
    COUNT(*)                            AS times_ordered,
    SUM(fo.quantity)                    AS total_units_sold,
    SUM(fo.net_revenue)                 AS total_revenue,
    ROUND(AVG(fo.discount_pct), 2)      AS avg_discount_pct
FROM gold.fact_orders fo
JOIN gold.dim_products dp ON fo.product_sk = dp.product_sk AND dp.is_current = TRUE
WHERE fo.order_status NOT IN ('cancelled', 'returned')
GROUP BY dp.product_id, dp.product_name, dp.category, dp.brand
ORDER BY total_revenue DESC;

-- Customer segment revenue
CREATE OR REPLACE VIEW gold.v_segment_revenue AS
SELECT
    dc.segment,
    dc.country,
    COUNT(DISTINCT dc.customer_id)      AS customer_count,
    SUM(fo.net_revenue)                 AS total_revenue,
    ROUND(AVG(fo.net_revenue), 2)       AS avg_order_value
FROM gold.fact_orders fo
JOIN gold.dim_customers dc ON fo.customer_sk = dc.customer_sk AND dc.is_current = TRUE
WHERE fo.order_status NOT IN ('cancelled', 'returned')
GROUP BY dc.segment, dc.country
ORDER BY total_revenue DESC;

COMMENT ON TABLE gold.fact_orders IS 'Central fact table for order line items. Grain = one row per order item.';
COMMENT ON TABLE gold.dim_customers IS 'SCD Type 2 customer dimension. is_current=TRUE for the active record.';
COMMENT ON TABLE gold.dim_products IS 'SCD Type 2 product dimension. Tracks price and category changes.';
COMMENT ON TABLE gold.dim_time IS 'Pre-populated date spine for 2024-2027.';
