-- This script handles setting up the triggers for the versioning tables.

-- Parameters:
-- * dag_schema : the schema of the DAG
-- * column_types : a dictionary of (name, type) pairs (these are the value columns)

-- Expectations:
-- * Source table already exists at dag_schema.source_table_name

-- Same advisory lock as initialize.sql: CREATE OR REPLACE FUNCTION / CREATE
-- TRIGGER take exclusive locks on shared versioned tables, so trigger setup
-- must not interleave with other versioning DDL. The upstream pg_trigger
-- existence check makes the common (already-created) case skip this entirely.
SELECT pg_advisory_xact_lock(hashtext('delphi_versioning_initialize'));

-- Record inserts into versioned table.
CREATE OR REPLACE FUNCTION after_insert_function_{{ params.dag_schema }}_{{ params.version_table_name }}()
RETURNS TRIGGER
LANGUAGE PLPGSQL AS $$
BEGIN

    -- Record insert command
    INSERT INTO {{ params.dag_schema }}_versioned.{{ params.version_table_name}}_audit
    (
        -- specific to nndss
        report_ts_nominal_start,
        report_ts_nominal_end,
        -- the templated name-type pairs
        {% for name, type in params.column_types.items() -%}
            {{ name }},
        {% endfor -%}
        report_ts_actual,
        pipeline_run_id,
        command,
        is_deleted
    )
    SELECT
        -- begin source-specific columns
        NEW_VERSION.report_ts_nominal_start,
        NEW_VERSION.report_ts_nominal_end,
        {% for name, type in params.column_types.items() -%}
            NEW_VERSION.{{ name }},
        {% endfor -%}
        NEW_VERSION.report_ts_actual,
        NEW_VERSION.pipeline_run_id,
        'I',
        NEW_VERSION.is_deleted
    FROM NEW_VERSION;

    RETURN NULL;
END;
$$;
-- Set new trigger. DROP first so a run that lost the advisory-lock race (the
-- upstream pg_trigger check passed before the winner committed) stays idempotent.
DROP TRIGGER IF EXISTS after_insert_{{ params.dag_schema }}_{{ params.version_table_name }} ON {{ params.dag_schema }}_versioned.{{ params.version_table_name }};
CREATE TRIGGER after_insert_{{ params.dag_schema }}_{{ params.version_table_name }}
AFTER INSERT
ON {{ params.dag_schema }}_versioned.{{ params.version_table_name }}
REFERENCING NEW TABLE AS NEW_VERSION
FOR EACH STATEMENT
EXECUTE FUNCTION after_insert_function_{{ params.dag_schema }}_{{ params.version_table_name }}();

-- Record updates of versioned table.
CREATE OR REPLACE FUNCTION after_update_function_{{ params.dag_schema }}_{{ params.version_table_name }}()
RETURNS TRIGGER
LANGUAGE PLPGSQL AS $$
BEGIN
    RAISE NOTICE '{{ params.dag_schema }}_versioned.{{ params.version_table_name }}_versions_audit update: %, %', NEW, NOW();

    -- Record update command
    INSERT INTO {{ params.dag_schema }}_versioned.{{ params.version_table_name}}_audit

    (
        report_ts_nominal_start,
        report_ts_nominal_end,
        {% for name, type in params.column_types.items() -%}
            {{ name }},
        {% endfor -%}
        report_ts_actual,
        pipeline_run_id,
        command,
        is_deleted
    )
    SELECT
        -- begin source-specific columns
        NEW_VERSION.report_ts_nominal_start,
        NEW_VERSION.report_ts_nominal_end,
        {% for name, type in params.column_types.items() -%}
            NEW_VERSION.{{ name }},
        {% endfor -%}
        NEW_VERSION.report_ts_actual,
        NEW_VERSION.pipeline_run_id,
        'U',
        NEW_VERSION.is_deleted
    FROM NEW_VERSION;

    RETURN NULL;

END;
$$;
-- Set new trigger.
DROP TRIGGER IF EXISTS after_update_{{ params.dag_schema }}_{{ params.version_table_name }} ON {{ params.dag_schema }}_versioned.{{ params.version_table_name }};
CREATE TRIGGER after_update_{{ params.dag_schema }}_{{ params.version_table_name }}
AFTER UPDATE
ON {{ params.dag_schema }}_versioned.{{ params.version_table_name }}
REFERENCING NEW TABLE AS NEW_VERSION
FOR EACH STATEMENT
EXECUTE FUNCTION after_update_function_{{ params.dag_schema }}_{{ params.version_table_name }}();

-- Refresh latest materialized view.
CREATE OR REPLACE FUNCTION after_anything_{{ params.dag_schema }}_{{ params.version_table_name }}()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    BEGIN

        REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.{{ params.version_table_name }}_latest;
        RETURN NULL;
    END;
$$;
-- Set new trigger.
DROP TRIGGER IF EXISTS after_anything_{{ params.dag_schema }}_{{ params.version_table_name }} ON {{ params.dag_schema }}_versioned.{{ params.version_table_name }};
CREATE TRIGGER after_anything_{{ params.dag_schema }}_{{ params.version_table_name }}
AFTER INSERT OR UPDATE OR DELETE
ON {{ params.dag_schema }}_versioned.{{ params.version_table_name }}
FOR EACH STATEMENT
EXECUTE FUNCTION after_anything_{{ params.dag_schema }}_{{ params.version_table_name }}();
