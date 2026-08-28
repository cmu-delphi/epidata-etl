-- Score the null (as-of snapshot) nowcast into {{ schema }}.{{ null_table }}.
-- Requires temp tables created by null_nowcast_setup.sql.
--
-- Jinja variables: schema, null_table, truth_table,
--                  dow (PostgreSQL DOW int),
--                  snap_to_dow (bool — True for weekly signals, False for daily),
--                  min_horizon, max_horizon (ints),
--                  missing_fill (SQL expression: either 0 or mr.value).

INSERT INTO {{ schema }}.{{ null_table }}
    (target, origin_date, target_end_date, horizon, geo_type, geo_value, null_wis, null_log_wis, null_data_available)
WITH null_forecast AS (
    SELECT mr.target,
           mr.origin_date,
           {% if snap_to_dow %}
           mr.origin_date + (gs.h * 7)
               - mod(EXTRACT(DOW FROM (mr.origin_date + (gs.h * 7)))::int - {{ dow }} + 7, 7)
           {% else %}
           mr.origin_date + gs.h
           {% endif %} AS target_end_date,
           gs.h AS horizon,
           mr.geo_type,
           mr.geo_value,
           COALESCE(ad.value, {{ missing_fill }}) AS value,
           (ad.value IS NOT NULL)                 AS data_available
    FROM {{ schema }}.most_recent_tmp mr
    CROSS JOIN generate_series({{ min_horizon }}, {{ max_horizon }}) gs(h)
    LEFT JOIN {{ schema }}.as_of_data_tmp ad
        ON  ad.target          = mr.target
        AND ad.origin_date     = mr.origin_date
        AND ad.geo_type        = mr.geo_type
        AND ad.geo_value       = mr.geo_value
        AND ad.target_end_date = {% if snap_to_dow %}
            mr.origin_date + (gs.h * 7)
                - mod(EXTRACT(DOW FROM (mr.origin_date + (gs.h * 7)))::int - {{ dow }} + 7, 7)
            {% else %}
            mr.origin_date + gs.h
            {% endif %}
)
SELECT nf.target,
       nf.origin_date,
       nf.target_end_date,
       nf.horizon,
       nf.geo_type,
       nf.geo_value,
       ABS(tt.true_value - nf.value)                  AS null_wis,
       ABS(ln(tt.true_value + 1) - ln(nf.value + 1)) AS null_log_wis,
       nf.data_available                              AS null_data_available
FROM null_forecast nf
JOIN {{ truth_table }} tt
  ON  tt.target          = nf.target
  AND tt.target_end_date = nf.target_end_date
  AND tt.geo_type        = nf.geo_type
  AND tt.geo_value       = nf.geo_value
ON CONFLICT (target, origin_date, target_end_date, geo_type, geo_value) DO NOTHING;
