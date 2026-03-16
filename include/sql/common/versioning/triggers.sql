-- This script handles setting up the triggers for the versioning tables.

-- Parameters:
-- * dag_schema : the schema of the DAG
-- * column_types : a dictionary of (name, type) pairs (these are the value columns)

-- Expectations:
-- * Source table already exists at dag_schema.source_table_name

-- Record inserts into versioned table.
CREATE OR REPLACE FUNCTION after_insert_function_{{ params.dag_schema }}()
RETURNS TRIGGER
LANGUAGE PLPGSQL AS $$
BEGIN

    -- Record insert command
    INSERT INTO {{ params.dag_schema }}_versioned.{{ params.sub_source}}_audit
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
-- Set new trigger.
CREATE TRIGGER after_insert_{{ params.dag_schema }}_{{ params.sub_source }}
AFTER INSERT
ON {{ params.dag_schema }}_versioned.{{ params.sub_source }}
REFERENCING NEW TABLE AS NEW_VERSION
FOR EACH STATEMENT
EXECUTE FUNCTION after_insert_function_{{ params.dag_schema }}();

-- Record updates of versioned table.
CREATE OR REPLACE FUNCTION after_update_function_{{ params.dag_schema }}()
RETURNS TRIGGER
LANGUAGE PLPGSQL AS $$
BEGIN
    RAISE NOTICE '{{ params.dag_schema }}_versioned.{{ params.sub_source }}_versions_audit update: %, %', NEW, NOW();

    -- Record update command
    INSERT INTO {{ params.dag_schema }}_versioned.{{ params.sub_source}}_audit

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
CREATE TRIGGER after_update_{{ params.dag_schema }}_{{ params.sub_source }}
AFTER UPDATE
ON {{ params.dag_schema }}_versioned.{{ params.sub_source }}
REFERENCING NEW TABLE AS NEW_VERSION
FOR EACH STATEMENT
EXECUTE FUNCTION after_update_function_{{ params.dag_schema }}();

-- AJJ note: we are disabling this for now to assess how much impact refreshing the materialized view has on backfills
-- AJJ: probably *don't* this for now, but possibly renew
-- Hypothetically we could turn off refreshes before a backfill, then turn them back on

-- Refresh latest materialized view.
-- CREATE OR REPLACE FUNCTION after_anything_{{ params.dag_schema }}()
-- RETURNS TRIGGER
-- LANGUAGE PLPGSQL
-- AS
-- $$
--     BEGIN

--         REFRESH MATERIALIZED VIEW {{ params.dag_schema }}_versioned.{{ params.sub_source }}_latest;
--         RETURN NULL;
--     END;
-- $$;
-- -- Set new trigger.
-- CREATE TRIGGER after_anything_{{ params.dag_schema }}_{{ params.sub_source }}
-- AFTER INSERT OR UPDATE OR DELETE
-- ON {{ params.dag_schema }}_versioned.{{ params.sub_source }}
-- FOR EACH STATEMENT
-- EXECUTE FUNCTION after_anything_{{ params.dag_schema }}();
