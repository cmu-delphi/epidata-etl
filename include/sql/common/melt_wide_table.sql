-- Melts N value columns of a wide table into long rows: one row per
-- (id_cols, measure) with the measure's name and its value. The inverse of
-- pivot_long_table.sql. Built for feeding smooth_long_table.sql, which takes
-- long input with the measure name as a partition column -- so NULL values
-- are kept, not dropped (NULL means "missing" to the smoother, and dropping
-- the row would instead mean "gap date", which prunes differently).
--
-- The VALUES-lateral form emits every measure in one scan of the source.
-- All value_cols must share a type family: the melted value column takes
-- their common type (mixed int/float widens per SQL UNION rules; int/text
-- errors outright).
--
-- Params:
--
--   id_cols (required) -- identifying columns copied through to every melted
--       row (e.g. time_value, geo_value).
--   value_cols (required) -- the wide columns to melt; each becomes a
--       measure named after itself.
--   measure_col (default 'measure') -- name of the output measure-name column.
--   value_col (default 'value') -- name of the output value column.
--   source, from_table_name, to_table_name -- input and output tables,
--       qualified as source.name.

{%- set id_cols = params.id_cols -%}
{%- set value_cols = params.value_cols -%}
{%- set measure_col = params.measure_col | default('measure') -%}
{%- set value_col = params.value_col | default('value') -%}
{%- set from_table = params.source ~ '.' ~ params.from_table_name -%}
{%- set to_table = params.source ~ '.' ~ params.to_table_name %}

DROP TABLE IF EXISTS {{ to_table }};

CREATE TABLE {{ to_table }} AS
SELECT
    {{ id_cols | join(', ') }},
    m.{{ measure_col }},
    m.{{ value_col }}
FROM {{ from_table }}
CROSS JOIN LATERAL (
    VALUES
        {% for c in value_cols -%}
        ('{{ c }}', {{ c }}){{ "," if not loop.last }}
        {% endfor -%}
) AS m({{ measure_col }}, {{ value_col }});
