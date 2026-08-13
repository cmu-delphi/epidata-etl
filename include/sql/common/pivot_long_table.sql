-- Pivots a long table (one row per (id_cols, measure)) back into one wide
-- row per id_cols, with one column per measure. The inverse of
-- melt_wide_table.sql, built for the melt -> smooth_long_table -> pivot
-- pipeline shape: the driving key set is every id_cols combination present
-- for ANY measure (a GROUP BY is a union by construction), so a measure
-- missing on a key combination -- e.g. trimmed by its own per-series bounds
-- in smooth_long_table -- comes back NULL there rather than gating the
-- other measures' rows.
--
-- Assumes at most one row per (id_cols, measure) (true of smooth_long_table
-- output); the MAX() below is only there to satisfy the aggregate syntax on
-- singleton groups, never to break ties.
--
-- Params:
--
--   id_cols (required) -- the columns identifying an output row.
--   measures (required) -- measure names to widen; each becomes an output
--       column of the same name, in list order.
--   measure_col (default 'measure') -- the input measure-name column.
--   value_col (default 'value') -- the input value column.
--   source, from_table_name, to_table_name -- input and output tables,
--       qualified as source.name.
--   index_cols (optional) -- if set, index the output on these columns and
--       ANALYZE.

{%- set id_cols = params.id_cols -%}
{%- set measures = params.measures -%}
{%- set measure_col = params.measure_col | default('measure') -%}
{%- set value_col = params.value_col | default('value') -%}
{%- set from_table = params.source ~ '.' ~ params.from_table_name -%}
{%- set to_table = params.source ~ '.' ~ params.to_table_name %}

DROP TABLE IF EXISTS {{ to_table }};

CREATE TABLE {{ to_table }} AS
SELECT
    {{ id_cols | join(', ') }},
    {% for c in measures -%}
    MAX({{ value_col }}) FILTER (WHERE {{ measure_col }} = '{{ c }}') AS {{ c }}{{ "," if not loop.last }}
    {% endfor -%}
FROM {{ from_table }}
GROUP BY {{ id_cols | join(', ') }};

{% if params.index_cols is defined and params.index_cols -%}
CREATE INDEX ON {{ to_table }} ({{ params.index_cols | join(', ') }});
ANALYZE {{ to_table }};
{%- endif %}
