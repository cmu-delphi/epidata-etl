-- Contains the logic for transforming a signal from geo to geo, assuming that
-- the input and output data is unnormalized counts data. If a geo-code we
-- expect to exist is not reported by the source, this code will fill it with
-- the population weighted average of the other geo-codes (this is because when
-- we normalize by the target code population, we do not include the missing
-- geo-code in the denominator).

-- Two kinds of nulls:
-- - Implicit: a source geo with no row at all. Never emitted, so it falls out of
--   the denominator and the present geos stand in for it (ave-fill).
-- - Explicit: a row that exists with a NULL or NaN value. params.explicit_null
--   maps each data column to 'ave' (default: treat like an implicit null) or
--   'zero' (the null is a real zero, so the geo stays in the denominator).
-- Every column has its own denominator, so one column's nulls never change
-- another column's result.

-- Tips:
-- - Understanding this query is easier if you look at the rendered version in
--   Airflow logs.

-- TODO: Experimental setting to improve performance.
-- See: https://wiki.postgresql.org/wiki/Tuning_Your_PostgreSQL_Server#work_mem
-- This setting lasts for the user session.
SET work_mem = '16MB';

{% macro present(col) -%}
{{ col }} IS NOT NULL AND CAST({{ col }} AS float4) != 'NaN'
{%- endmacro %}
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
-- Precomputed pairwise population intersections for the (from_code, to_code) pair.
WITH crosswalk AS (
  SELECT
      from_val AS {{ params.from_code }},
      to_val AS {{ params.to_code }},
      pop
  FROM
      {{ params.crosswalk_table_name }}_pairs
  WHERE
      from_type = '{{ params.from_code }}' AND to_type = '{{ params.to_code }}'
),
-- Precomputed total population per from_code geography. Used to convert counts
-- to rates before imputing missing from_codes.
source_pop AS (
  SELECT
      geo_val AS {{ params.from_code }},
      CAST(pop AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }}_geo_pop
  WHERE
      geo_type = '{{ params.from_code }}'
),
-- Precomputed total population per to_code geography. Used to scale imputed
-- rates back to counts after aggregation.
target_pop AS (
  SELECT
      geo_val AS {{ params.to_code }},
      CAST(pop AS float) AS pop
  FROM
      {{ params.crosswalk_table_name }}_geo_pop
  WHERE
      geo_type = '{{ params.to_code }}'
)
-- This is the main query. Roughly, it does the following:
-- 1. We combine the data table with the crosswalk table on the source geocode
--    and the per-geo total population tables.
-- 2. We weigh the value in each data column by the population fraction of the
--    source geo that intersects with the target geo.
-- 3. Then we sum over all the contributions of each source geo to a given
--    target geo and normalize.
--
-- The ave-fill denominator is SUM(crosswalk.pop) FILTERed to the present values of
-- each column, in the same GROUP BY. Keep it inline: a CTE joined on the group keys
-- gets misestimated as rows=1 and planned as a nested loop (see
-- tests/common/geomap/test_fill_ave_denominator.py).
SELECT
    {% for group_col in params.group_by_cols -%}
       data_table.{{ group_col }},
    {% endfor -%}
    crosswalk.{{ params.to_code }} AS {{ params.to_geo_col }},
    -- Population-weighted sum over present source geos, scaled from the present
    -- population (the column's own denominator) up to the full target population.
    {% for data_col, data_col_to in params.data_cols -%}
    {% if params.explicit_null[data_col] == 'zero' -%}
        SUM(COALESCE(NULLIF(CAST({{ data_col }} AS float8), 'NaN'), 0) / source_pop.pop * crosswalk.pop)
          / SUM(crosswalk.pop) * MAX(target_pop.pop) AS {{ data_col_to }}{{ "," if not loop.last }}
    {% else -%}
        SUM(NULLIF(CAST({{ data_col }} AS float8), 'NaN') / source_pop.pop * crosswalk.pop)
          / NULLIF(SUM(crosswalk.pop) FILTER (WHERE {{ present(data_col) }}), 0)
          * MAX(target_pop.pop) AS {{ data_col_to }}{{ "," if not loop.last }}
    {% endif -%}
    {% endfor -%}
FROM
    {{ params.source }}.{{ params.from_table_name }} data_table
-- INNER join: only present source geos that intersect a target geo. Missing
-- source geos are handled by the denominator, not by emitting rows.
JOIN
    crosswalk
ON
    data_table.{{ params.from_geo_col }} = crosswalk.{{ params.from_code }}
-- LEFT joins: a from/to geo absent from the pop table nulls the numerator term
-- (so it contributes nothing) without dropping the row from SUM(crosswalk.pop).
LEFT JOIN
    source_pop
ON
    crosswalk.{{ params.from_code }} = source_pop.{{ params.from_code }}
LEFT JOIN
    target_pop
ON
    crosswalk.{{ params.to_code }} = target_pop.{{ params.to_code }}
WHERE
    -- Drop NULLs that arise in the keys (time_value, etc.).
    {% for group_col in params.group_by_cols -%}
      data_table.{{ group_col }} IS NOT NULL AND
    {% endfor -%}
    -- Any data filtering goes here (query planner will do this early). Note that
    -- for long source tables this selects the correct source-geo subset over
    -- which the average-fill denominator is computed.
    {{ params.filter_conditions }}
GROUP BY
    {% for group_col in params.group_by_cols -%}
       data_table.{{ group_col }},
    {% endfor -%}
    crosswalk.{{ params.to_code }}
HAVING
    -- No-op safety net: _pairs.to_val is NOT NULL (see build_crosswalk_aggregates).
    crosswalk.{{ params.to_code }} IS NOT NULL
    -- Keep a group only if at least one column has something to report.
    AND (FALSE
    {% for data_col, data_col_to in params.data_cols -%}
        OR {% if params.explicit_null[data_col] == 'zero' %}TRUE{% else %}COUNT(*) FILTER (WHERE {{ present(data_col) }}) > 0{% endif %}
    {% endfor -%}
    )
-- Best-effort physical locality for versioning; smoothing and versioning UPDATEs
-- mostly undo it (see docs/PERFORMANCE.md).
ORDER BY
  crosswalk.{{ params.to_code }},
  {% for group_col in params.group_by_cols -%}
    {% if not loop.last -%}
      data_table.{{ group_col }},
    {% else -%}
      data_table.{{ group_col }}
    {% endif -%}
  {% endfor -%};
