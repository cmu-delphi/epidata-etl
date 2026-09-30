-- This step always rebuilds the table from the raw table.
DROP TABLE IF EXISTS {{ params.dag_id }}.{{ params.to_table_name }};

-- Normalizing does four things:
-- 1. Sums across the age column patagegroup and the hrr name column
--    pathrrname. The source sometimes uses the wrong hrr name; the
--    intersection of hrr 304 and county 42105 is labeled both PA - Erie and
--    NY - Rochester.
-- 2. Drops rows with a NULL service date or NULL geo value.
-- 3. Drops service dates after the report date.
-- 4. Drops the first of each month, which has anomalously high values.
--
-- One grouped pass per native geo (county, hrr), UNION ALL'd into a single
-- table keyed by (geo_type, geo_value, time_value). The sums cast to float8 so
-- the whole downstream melt, smooth and pivot chain uses one numeric type.
-- Counts are integers, so the float8 sums stay exact, and geomapped values are
-- float8 already.
CREATE TABLE {{ params.dag_id }}.{{ params.to_table_name }} AS
{% for geo_type, geo_level_col in params.geo_levels -%}
SELECT
   '{{ geo_type }}' AS geo_type,
   {{ geo_level_col }}::text AS geo_value,
   servicedate AS time_value,
{% for data_col in params.data_columns -%}
   sum({{ data_col }})::float8 as {{ data_col }}{{"" if loop.last else ", " }}
{% endfor -%}
FROM {{ params.dag_id }}.{{ params.from_table_name }}
WHERE
    servicedate IS NOT NULL AND
    -- No data from after the report date.
    servicedate <= '{{ params.current_date }}' AND
    -- Data nominally exists before this date, but it is very sparse and bleeds
    -- into the impossible (1753-01-01).
    servicedate >= '{{ params.data_start_date }}' AND
    {{ geo_level_col }} IS NOT NULL AND
    -- The first of the month holds garbage data.
    EXTRACT(DAY FROM servicedate) != 1
GROUP BY
    servicedate, {{ geo_level_col }}
{{ "UNION ALL" if not loop.last }}
{% endfor -%};
