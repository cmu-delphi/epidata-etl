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
        -- Future dates and junk sentinels (README § Data quality).
        AND parquet_source.reference_date <= strptime('{{ params.now }}', '%Y%m%d')::DATE
        AND parquet_source.reference_date >= GREATEST('2010-01-01'::DATE, '{{ params.reference_date_cutoff }}'::DATE)
        -- time_window_days < 0 keeps the full history (README § Time window).
        {% if params.time_window_days >= 0 -%}
        AND parquet_source.reference_date >= strptime('{{ params.now }}', '%Y%m%d')::DATE - {{ params.time_window_days }}
        {% endif -%}
)
SELECT
    state,
    zip,
    -- The second grouping set sums every stratum, unknown age (NULL) included, into "All".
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
