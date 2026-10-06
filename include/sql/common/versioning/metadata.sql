-- Maintain the metadata tables of a versioned table.
--
-- The metadata tables are plain tables, not materialized views. Readers are
-- never blocked: writes are row-level, and readers see the previous contents
-- until the ingest transaction commits.
--
-- Two modes:
-- * incremental (default): upsert the ingest delta, read from the temp tables
--   `_enriched` (ingest-enrich.sql: every changed source row, with its keys)
--   and `_inserted` (ingest-insert.sql: keys and version start of every row
--   the ingest inserted). Run in the same transaction as the ingest.
-- * rebuild (metadata_rebuild = true): delete all rows and repopulate from a
--   full scan of the versioned table. Use it after a pipeline_runs rollback
--   or any migration that edits versioned rows, which the incremental mode
--   cannot see (see ../../migrations/AGENTS.md).
--
-- The incremental mode is correct because the versioned table only grows:
-- every row in `_enriched` becomes (or already is) a row in the versioned
-- table, and no step removes keys, time values, or version starts.
--
-- Jinja parameters:
--   dag_schema, version_table_name, primary_keys, metadata_keys
--   metadata_rebuild (optional, default false)

{% set rebuild = params.metadata_rebuild | default(false) -%}
{% set table = params.dag_schema ~ '_versioned.' ~ params.version_table_name -%}
{% set meta = params.dag_schema ~ '_versioned.metadata_' ~ params.version_table_name -%}
{% set meta_name = 'metadata_' ~ params.version_table_name -%}
{% set has_signal = "signal" in params.primary_keys -%}
{% set source = table if rebuild else '_enriched' -%}
{% set versions_source = table if rebuild else '_inserted' -%}
{% set groupby_keys = params.primary_keys | reject("equalto", "time_value") | reject("equalto", "sample_index") | list -%}

-- Create the tables with the column types of the versioned table.
-- The unique indices are the ON CONFLICT targets below.
CREATE TABLE IF NOT EXISTS {{ meta }}_time_value AS
SELECT {% if has_signal %}signal, {% endif %}time_value
FROM {{ table }}
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS {{ meta_name }}_time_value_key
    ON {{ meta }}_time_value ({% if has_signal %}signal, {% endif %}time_value) NULLS NOT DISTINCT;

CREATE TABLE IF NOT EXISTS {{ meta }}_all_versions AS
SELECT report_ts_nominal_start{% if has_signal %}, signal{% endif %}
FROM {{ table }}
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS {{ meta_name }}_all_versions_key
    ON {{ meta }}_all_versions (report_ts_nominal_start{% if has_signal %}, signal{% endif %}) NULLS NOT DISTINCT;

CREATE TABLE IF NOT EXISTS {{ meta }}_other_keys AS
SELECT {{ params.metadata_keys | join(", ") }}
FROM {{ table }}
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS {{ meta_name }}_other_keys_key
    ON {{ meta }}_other_keys ({{ params.metadata_keys | join(", ") }}) NULLS NOT DISTINCT;

CREATE TABLE IF NOT EXISTS {{ meta }}_coverage_crossref AS
SELECT
    '{{ params.dag_schema }}'::text AS source,
    {{ groupby_keys | join(", ") }},
    MIN(time_value) AS min_time_value,
    MAX(time_value) AS max_time_value
FROM {{ table }}
GROUP BY {{ groupby_keys | join(", ") }}
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS {{ meta_name }}_coverage_crossref_key
    ON {{ meta }}_coverage_crossref ({{ groupby_keys | join(", ") }}) NULLS NOT DISTINCT;

{% if rebuild -%}
-- DELETE, not TRUNCATE: TRUNCATE takes an ACCESS EXCLUSIVE lock and blocks readers.
DELETE FROM {{ meta }}_time_value;
DELETE FROM {{ meta }}_all_versions;
DELETE FROM {{ meta }}_other_keys;
DELETE FROM {{ meta }}_coverage_crossref;
{% endif -%}

INSERT INTO {{ meta }}_time_value
SELECT DISTINCT {% if has_signal %}signal, {% endif %}time_value
FROM {{ source }}
ON CONFLICT DO NOTHING;

-- Version starts come from the rows the ingest actually inserted, so this
-- needs no copy of ingest-insert.sql's case logic.
INSERT INTO {{ meta }}_all_versions
SELECT DISTINCT report_ts_nominal_start{% if has_signal %}, signal{% endif %}
FROM {{ versions_source }}
ON CONFLICT DO NOTHING;

INSERT INTO {{ meta }}_other_keys
SELECT DISTINCT {{ params.metadata_keys | join(", ") }}
FROM {{ source }}
ON CONFLICT DO NOTHING;

INSERT INTO {{ meta }}_coverage_crossref AS crossref
SELECT
    '{{ params.dag_schema }}',
    {{ groupby_keys | join(", ") }},
    MIN(time_value),
    MAX(time_value)
FROM {{ source }}
GROUP BY {{ groupby_keys | join(", ") }}
ON CONFLICT ({{ groupby_keys | join(", ") }}) DO UPDATE SET
    min_time_value = LEAST(crossref.min_time_value, EXCLUDED.min_time_value),
    max_time_value = GREATEST(crossref.max_time_value, EXCLUDED.max_time_value)
-- Skip no-op updates; they only make dead tuples.
WHERE EXCLUDED.min_time_value < crossref.min_time_value
   OR EXCLUDED.max_time_value > crossref.max_time_value;
