-- DuckDB dialect. Normalize the raw parquet (view `parquet_source`) in one
-- pass before it reaches Postgres; ~6% of rows survive. See
-- dags/delphi_nickel/docs/README.md § Normalize in DuckDB, before Postgres.
WITH filtered AS (
    SELECT
        state,
        -- Restore leading zeros lost to an int64 column upstream (README § Data quality).
        CASE WHEN length(zip) IN (3, 4) THEN lpad(zip, 5, '0') ELSE zip END AS zip,
        -- "<1" alone is tiny (all birthdays are reported as Jan 1); merge it into "1-4".
        CASE WHEN age_group IN ('<1', '1-4') THEN '0-4' ELSE age_group END AS age_group,
        -- Rename the delphi_* buckets to the signal suffixes (README § encountertype).
        CASE encountertype
            {% for old_val, new_val in params.encountertype_map -%}
            WHEN '{{ old_val }}' THEN '{{ new_val }}'
            {% endfor -%}
        END AS encountertype,
        reference_date AS time_value,
        {% for signal_col in params.signal_columns -%}
        {{ signal_col }}{{ "," if not loop.last }}
        {% endfor -%}
    FROM parquet_source
    -- Qualified: the SELECT list reuses these names, and DuckDB can bind an alias in WHERE.
    WHERE
        NOT ({% for key in params.geo_cols %}parquet_source.{{ key }} IS NULL{{ " AND " if not loop.last }}{% endfor %})
        AND parquet_source.encountertype IN {{ params.encountertypes_to_keep }}
        -- The run's date span (README § Time window), which also drops future dates.
        AND parquet_source.reference_date BETWEEN '{{ params.date_from }}'::DATE AND '{{ params.date_to }}'::DATE
        -- Junk sentinels (README § Data quality).
        AND parquet_source.reference_date >= '{{ params.global_min_date }}'::DATE
)
SELECT
    state,
    zip,
    -- The second grouping set sums every stratum. Unknown age (NULL) is included in the "All" group.
    CASE WHEN GROUPING(age_group) = 1 THEN 'All' ELSE age_group END AS age_group,
    time_value,
    {% for signal_col in params.signal_columns -%}
    {% set outer_loop = loop -%}
    {% for encountertype_group in params.encountertype_groups -%}
    SUM({{ signal_col }}) FILTER (WHERE encountertype = '{{ encountertype_group }}')::REAL
        AS {{ signal_col }}_{{ encountertype_group }}{{ "," if not (loop.last and outer_loop.last) }}
    {% endfor -%}
    {% endfor -%}
FROM filtered
GROUP BY GROUPING SETS ((state, zip, age_group, time_value), (state, zip, time_value))
-- Drop the unknown-age stratum. Its counts are already in "All".
HAVING GROUPING(age_group) = 1 OR age_group IS NOT NULL
