-- Normalize the raw VHA cases table into a long, per-facility table.
-- Output columns: (signal, geo_type='vha_catchment', geo_value, time_value, value).
-- Censored counts ('< 11') -> params.censored_value (5, the midpoint of 0-10); any other
-- non-numeric value is missing -> NULL.
-- Every facility, co-located ones included, passes through as its own vha_catchment. Co-located
-- facilities (Long Beach, New York Harbor) are given their own counties in the crosswalk, so their
-- cases add into the aggregate geos during geomapping rather than being folded in here.
--
-- One raw file carries one reference date, and a run stages a window of them, so
-- this is called once per staged file with that file's time_value. The destination table is
-- created once, up front, by the caller.
INSERT INTO {{ params.source }}.{{ params.to_table_name }} (signal, geo_type, geo_value, time_value, value)
SELECT
    p.pathogen_id || '_cases_cumulative' AS signal,
    'vha_catchment' AS geo_type,
    lower(btrim(d.facility)) AS geo_value,
    DATE '{{ params.time_value }}' AS time_value,
    SUM(CASE WHEN replace(d.totalcasecount, ',', '') ~ '^[0-9]+$'
            THEN CAST(replace(d.totalcasecount, ',', '') AS double precision)
            WHEN replace(d.totalcasecount, ' ', '') = '<11' THEN {{ params.censored_value }}
            ELSE NULL END) AS value
FROM {{ params.source }}.{{ params.from_table_name }} d
JOIN (VALUES
    {% for raw_label, pathogen_id in params.pathogen_pairs -%}
    ('{{ raw_label }}', '{{ pathogen_id }}'){{ "," if not loop.last else "" }}
    {% endfor -%}
) AS p(raw_label, pathogen_id)
  ON lower(btrim(d.pathogen)) = p.raw_label
GROUP BY 1, 2, 3, 4;
