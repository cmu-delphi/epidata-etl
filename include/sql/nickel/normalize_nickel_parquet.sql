-- DuckDB dialect. Normalize the raw Nickel parquet (view `parquet_source`)
-- in one pass, before any row reaches Postgres. Only ~6% of raw rows survive
-- the filters, so filtering here avoids loading, deleting, and rewriting the
-- other ~94% on RDS. See dags/delphi_nickel/docs/README.md § Pipeline
-- structure.
WITH filtered AS (
    SELECT
        state,
        -- Zero-pad zip codes that lost leading zeros round-tripping through
        -- an int64 parquet column upstream. See README.md § Data quality.
        CASE WHEN length(zip) IN (3, 4) THEN lpad(zip, 5, '0') ELSE zip END AS zip,
        -- Combine "<1" with "1-4". All patient birthdays are reported as
        -- Jan 1, so "<1" alone is tiny with wide CIs at the start of each
        -- calendar year.
        CASE WHEN age_group IN ('<1', '1-4') THEN '0-4' ELSE age_group END AS age_group,
        -- Keep only the grouped delphi_* buckets, renamed to the signal
        -- suffixes. Raw codes are archival. See README.md § encountertype.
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
    WHERE
        NOT ({% for key in params.geo_cols %}{{ key }} IS NULL{{ " AND " if not loop.last }}{% endfor %})
        AND encountertype IN {{ params.encountertypes_to_keep }}
        -- Drop future dates and junk sentinel dates. See README.md
        -- § Data quality.
        AND reference_date <= strptime('{{ params.now }}', '%Y%m%d')::DATE
        AND reference_date >= GREATEST('2010-01-01'::DATE, '{{ params.reference_date_cutoff }}'::DATE)
)
SELECT
    state,
    zip,
    -- The second grouping set omits age_group, so it sums every stratum
    -- including unknown age (NULL) into "All".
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
