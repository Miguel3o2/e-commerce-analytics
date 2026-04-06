-- macros/generate_date_spine.sql
-- Reusable macro to generate a series of dates

{% macro generate_date_spine(start_date, end_date) %}
    SELECT
        generate_series(
            '{{ start_date }}'::DATE,
            '{{ end_date }}'::DATE,
            '1 day'::INTERVAL
        )::DATE AS date_day
{% endmacro %}


-- macros/assert_accepted_range.sql
-- Generic test: value must be between min and max
{% macro test_accepted_range(model, column_name, min_value, max_value) %}
    SELECT {{ column_name }}
    FROM {{ model }}
    WHERE {{ column_name }} < {{ min_value }}
       OR {{ column_name }} > {{ max_value }}
{% endmacro %}


-- macros/is_incremental_date.sql
-- Returns a WHERE clause to filter to the last N days
-- Used in incremental models to avoid full table scans
{% macro incremental_date_filter(timestamp_col, lookback_days=3) %}
    {% if is_incremental() %}
        {{ timestamp_col }} >= NOW() - INTERVAL '{{ lookback_days }} days'
    {% else %}
        TRUE
    {% endif %}
{% endmacro %}
