-- Current values of every scored stream of a pipeline, for the flash lookback.
-- The lookback is anchored on the newest date in the data, not on today,
-- because a source can lag real time by weeks.
WITH current_rows AS (
    SELECT
        signal,
        geo_type,
        geo_value,
        {% for column in params.extra_key_cols -%}
        {{ column }},
        {% endfor -%}
        time_value,
        value
    FROM {{ params.pipeline_id }}_versioned.main
    WHERE report_ts_nominal_end IS NULL
      AND NOT is_deleted
      AND value IS NOT NULL
      AND geo_type IN ({% for geo_type in params.geo_types %}'{{ geo_type }}'{{ ", " if not loop.last }}{% endfor %})
      {% if params.excluded_fill_methods -%}
      AND fill_method NOT IN ({% for fill_method in params.excluded_fill_methods %}'{{ fill_method }}'{{ ", " if not loop.last }}{% endfor %})
      {% endif -%}
)
SELECT current_rows.*
FROM current_rows
WHERE time_value >= (SELECT max(time_value) FROM current_rows) - {{ params.history_days }};
