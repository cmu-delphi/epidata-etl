-- grabs any row with a particular value in geo_col, returning a fixed
-- `geo_value` for example, the national value in nssp is any column with
-- geography = 'United States' this returns a table with those values, and
-- geo_value = "us"
DROP TABLE IF EXISTS {{ params.to_table_name }};

CREATE TABLE {{ params.to_table_name }} AS
SELECT {{ params.other_keys }}, {{ params.out_geo_value }} as geo_value, {{ params.vals }}
FROM {{ params.from_table_name }} dt
WHERE {{ params.filter }};
