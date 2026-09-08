-- Normalize the raw VA vaccines table into a long, per-state table.
-- Output columns: (signal, geo_type='state', geo_value, time_value, value).
-- value is ThisSeasonCount (season-to-date) for flu and covid, signal {pathogen}_vaccines_season_cumulative.
-- RSV also publishes the lifetime count under rsv_vaccines_lifetime_cumulative (AnySeasonCount). 
-- Non-US codes (PH, Other) are dropped. Suppressed counts ('< 11') and any non-numeric value -> NULL.
--
-- See the note in normalize_cases.sql
INSERT INTO {{ params.source }}.{{ params.to_table_name }} (signal, geo_type, geo_value, time_value, value)
SELECT
    v.pathogen_id || '_vaccines_season_cumulative' AS signal,
    'state' AS geo_type,
    lower(btrim(d.facility)) AS geo_value,
    DATE '{{ params.time_value }}' AS time_value,
    CASE WHEN replace(d.thisseasoncount, ',', '') ~ '^[0-9]+$'
         THEN CAST(replace(d.thisseasoncount, ',', '') AS double precision)
         ELSE NULL END AS value
FROM {{ params.source }}.{{ params.from_table_name }} d
JOIN (VALUES
    {% for raw_label, pathogen_id in params.vaccine_pairs -%}
    ('{{ raw_label }}', '{{ pathogen_id }}'){{ "," if not loop.last else "" }}
    {% endfor -%}
) AS v(raw_label, pathogen_id)
  ON lower(btrim(d.vaccine)) = v.raw_label
WHERE lower(btrim(d.facility)) NOT IN (
    {% for code in params.drop_codes -%}
    '{{ code }}'{{ "," if not loop.last else "" }}
    {% endfor -%}
)

UNION ALL

SELECT
    'rsv_vaccines_lifetime_cumulative' AS signal,
    'state' AS geo_type,
    lower(btrim(d.facility)) AS geo_value,
    DATE '{{ params.time_value }}' AS time_value,
    CASE WHEN replace(d.anyseasoncount, ',', '') ~ '^[0-9]+$'
         THEN CAST(replace(d.anyseasoncount, ',', '') AS double precision)
         ELSE NULL END AS value
FROM {{ params.source }}.{{ params.from_table_name }} d
WHERE lower(btrim(d.vaccine)) = 'rsv'
  AND lower(btrim(d.facility)) NOT IN (
    {% for code in params.drop_codes -%}
    '{{ code }}'{{ "," if not loop.last else "" }}
    {% endfor -%}
  );
