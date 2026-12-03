
{% macro generate_date_spine(start_date, end_date) %}
    SELECT
        generate_series(
            '{{ start_date }}'::DATE,
            '{{ end_date }}'::DATE,
            '1 day'::INTERVAL
        )::DATE AS date_day
{% endmacro %}


{% macro test_accepted_range(model, column_name, min_value, max_value) %}
    SELECT {{ column_name }}
    FROM {{ model }}
    WHERE {{ column_name }} < {{ min_value }}
       OR {{ column_name }} > {{ max_value }}
{% endmacro %}


{% macro incremental_date_filter(timestamp_col, lookback_days=3) %}
    {% if is_incremental() %}
        {{ timestamp_col }} >= NOW() - INTERVAL '{{ lookback_days }} days'
    {% else %}
        TRUE
    {% endif %}
{% endmacro %}
