-- Merges the population_served values of one source table into the shared
-- sewershed population table. delphi_nwss and delphi_nwss_wval both run this.
--
-- Each sewershed keeps one observation: the one with the latest date, and on a
-- tie the largest population_served. This is a maximum over (as_of,
-- population_served), so the result does not depend on which pipeline runs
-- first, and a backfill of old files never replaces a newer value. The two
-- sources can disagree at almost the same date (different sources report
-- different populations for the same plant); the rule keeps the result stable.
--
-- Params:
--   from_table  schema-qualified source table
--   site_expr   expression for the sewershed id, without any "ID:" prefix
--   date_expr   expression for the observation date
--   pop_expr    expression for population_served
--   source      name of the pipeline that wrote the row

-- Both pipelines can create the table at the same time; the lock serializes them.
SELECT pg_advisory_xact_lock(hashtext('{{ params.table_name }}'));

CREATE TABLE IF NOT EXISTS {{ params.table_name }} (
    geo_value TEXT PRIMARY KEY,
    population_served DOUBLE PRECISION NOT NULL,
    as_of DATE NOT NULL,
    source TEXT NOT NULL
);

INSERT INTO {{ params.table_name }} AS current_value (geo_value, population_served, as_of, source)
SELECT DISTINCT ON (geo_value) geo_value, population_served, as_of, '{{ params.source }}'
FROM (
    SELECT
        {{ params.site_expr }} AS geo_value,
        CAST({{ params.pop_expr }} AS DOUBLE PRECISION) AS population_served,
        CAST({{ params.date_expr }} AS DATE) AS as_of
    FROM {{ params.from_table }}
) observations
WHERE population_served > 0 AND as_of IS NOT NULL
ORDER BY geo_value, as_of DESC, population_served DESC
ON CONFLICT (geo_value) DO UPDATE
SET population_served = EXCLUDED.population_served, as_of = EXCLUDED.as_of, source = EXCLUDED.source
WHERE (EXCLUDED.as_of, EXCLUDED.population_served) > (current_value.as_of, current_value.population_served);
