-- always overwrite, the old table continues to be present
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

-- moving to a normalized table we do a couple of things
-- 1. sum across the age column patagegroup and the hrr name column pathrrname; they seem to use the wrong hrr name occasionally; for example the intersection of hrr 304 and county 42105 is labeled as both PA - Erie and NY - Rochester.
-- 2. drop various columns where NULLs make them uninterpretable
-- 3. filter out time travelling data
-- 4. drop the first of each month, because it has anomalously high values
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
-- keys
   servicedate AS time_value,
   {{ params.geo_level_col }} AS geo_value,
-- summing the data
{% for data_col in params.data_columns -%}
   sum({{ data_col }}) as {{ data_col }}{{"" if loop.last else ", " }}
{% endfor -%}
FROM {{ params.source }}.{{ params.from_table_name }}
WHERE
    -- the date must not be null
    servicedate IS NOT NULL AND
    -- the date must not be in the future
    servicedate <= '{{ params.current_date }}' AND
    -- while there is nominally data before this date, it's very sparse, and
    -- bleeds into the impossible (1753-01-01)
    servicedate >= '{{ params.data_start_date }}' AND
    -- the geo level we're summing to shouldn't be NULL
    {{ params.geo_level_col }} IS NOT NULL AND
    -- the first has garbage data and we should exclude it
    EXTRACT(DAY FROM servicedate) != 1
GROUP BY
-- actual group keys to sum over;
    servicedate, {{ params.geo_level_col }};

-- TODO filter to only the last 6 months of data

-- TODO add a way to handle nulls in different columns
