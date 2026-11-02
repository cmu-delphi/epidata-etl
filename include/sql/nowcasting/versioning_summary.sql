WITH ordered AS (
    SELECT
        signal,
        geo_type,
        geo_value,
        time_value::date AS reference_date,
        report_ts_nominal_start,
        value,
        LAG(value) OVER (
            PARTITION BY signal, geo_type, geo_value, time_value
            ORDER BY report_ts_nominal_start
        ) AS prev_value
    FROM {{ params.versioned_schema }}.{{ params.versioned_table }}
    WHERE is_deleted = FALSE
      {{ params.fill_method_filter }}
      AND signal = ANY(ARRAY['{{ params.signals | join("', '") }}'])
      AND time_value BETWEEN '{{ params.start_date }}' AND '{{ params.end_date }}'
)
SELECT
    signal,
    geo_type,
    geo_value,
    reference_date,
    COUNT(CASE WHEN prev_value IS NULL OR value != prev_value THEN 1 END) AS n_revisions,
    CASE WHEN MAX(value) > 0
         THEN (MAX(value) - MIN(value)) / MAX(value)
         ELSE 0.0 END AS rel_spread,
    (MAX(CASE WHEN prev_value IS NULL OR value != prev_value
              THEN report_ts_nominal_start END)::date
     - reference_date) / 7 AS weeks_to_final
FROM ordered
GROUP BY signal, geo_type, geo_value, reference_date
