-- Create the latest table of a versioned table and the shared update_times
-- table. This is separate from initialize.sql so that existing deployments get
-- these tables without a rerun of initialize.sql, which would rebuild dropped
-- indices on the versioned table.
--
-- The latest table is made empty. versioning_setup_task fills it from the open
-- rows with latest.sql (latest_mode = rebuild).
--
-- Parameters:
-- * pipeline_run_schema : the schema of the pipeline run metadata tables
-- * dag_schema : the schema of the DAG
-- * column_types : a dictionary of (name, type) pairs for every column, key and value alike
-- * primary_keys : a list of the key columns
-- * version_table_name : the versioned table that the latest table follows

-- Same exclusive advisory lock as initialize.sql.
SELECT pg_advisory_xact_lock(hashtext('delphi_versioning_initialize'));

{% set latest = params.dag_schema ~ '_versioned.latest_' ~ params.version_table_name -%}

-- Commit time of the last write to each table group. Written by update-time.sql
-- and read by the API.
CREATE TABLE IF NOT EXISTS {{ params.pipeline_run_schema }}.update_times (
    dag_name TEXT NOT NULL,
    version_table_name TEXT NOT NULL,
    archive_update_time TIMESTAMPTZ,
    latest_update_time TIMESTAMPTZ,
    metadata_update_time TIMESTAMPTZ,
    PRIMARY KEY (dag_name, version_table_name)
);

-- One row per key with its current value, i.e. the open rows of the versioned
-- table without the interval columns. latest.sql keeps it up to date.
-- No audit triggers and no FK to pipeline_runs: the versioned table is the record.
CREATE TABLE IF NOT EXISTS {{ latest }} (
    report_ts_nominal_start TIMESTAMP NOT NULL,
    {% for name, type in params.column_types.items() -%}
        {{ name }} {{ type }},
    {% endfor -%}
    pipeline_run_id INT NOT NULL,
    report_ts_actual TIMESTAMP
);

-- ON CONFLICT target of latest.sql.
CREATE UNIQUE INDEX IF NOT EXISTS latest_{{ params.version_table_name }}_key ON {{ latest }} (
    {{ params.primary_keys | join(", ") }}
) NULLS NOT DISTINCT;
