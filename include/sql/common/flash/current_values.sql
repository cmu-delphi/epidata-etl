-- Current values of every scored stream of a pipeline, for the flash lookback.
-- The lookback of a signal is anchored on the newest date of that signal, not
-- on today, because a source can lag real time by weeks and signals of one
-- source can lag each other.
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
      AND value <> 'NaN'
      AND geo_type IN ({% for geo_type in params.geo_types %}'{{ geo_type }}'{{ ", " if not loop.last }}{% endfor %})
      {% if params.excluded_fill_methods -%}
      AND fill_method NOT IN ({% for fill_method in params.excluded_fill_methods %}'{{ fill_method }}'{{ ", " if not loop.last }}{% endfor %})
      {% endif -%}
), anchored AS (
    SELECT
        current_rows.*,
        max(time_value) OVER (PARTITION BY signal) AS newest_time_value,
        max(time_value) OVER () AS source_newest_time_value
    FROM current_rows
)
SELECT
    signal,
    geo_type,
    geo_value,
    {% for column in params.extra_key_cols -%}
    {{ column }},
    {% endfor -%}
    time_value,
    value
FROM anchored
WHERE time_value >= newest_time_value - {{ params.history_days }}
  -- A signal that is a full lookback behind the source has stopped; do not score it.
  AND newest_time_value >= source_newest_time_value - {{ params.history_days }};
