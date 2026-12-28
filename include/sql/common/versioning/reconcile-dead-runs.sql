-- Clean up after ingests that registered a pipeline_runs row but never finished.
-- An ingest stamps finished_at in the transaction that commits its versioned rows,
-- so a run with finished_at NULL left no versioned rows. It may have left rows in
-- the latest table, whose upsert commits first. For each dead run this script:
-- 1. Deletes its rows from the latest table and restores those keys from the open
--    rows of the versioned table. Keys that the run introduced just disappear.
-- 2. Deletes its pipeline_runs row, so it cannot skew is_latest or next_pipeline_ts
--    in ingest-setup.sql.
-- Only one ingest of a versioned table runs at a time, so every unfinished run
-- that started before this one is dead. Tables without a latest table only get step 2.
--
-- Jinja parameters:
--   dag_schema, version_table_name
--   pipeline_run_schema (optional, default versioning)
--   max_age_hours (optional, default 0): only runs started more than this long ago
--   run_ids (optional): only these runs

{% set runs = (params.pipeline_run_schema | default('versioning')) ~ '.pipeline_runs' -%}
{% set update_times = (params.pipeline_run_schema | default('versioning')) ~ '.update_times' -%}
{% set versioned_schema = params.dag_schema ~ '_versioned' -%}
{% set latest_name = 'latest_' ~ params.version_table_name -%}

DO $$
DECLARE
    dead_runs INT[];
    latest REGCLASS := to_regclass('{{ versioned_schema }}.{{ latest_name }}');
    key_index REGCLASS := to_regclass('{{ versioned_schema }}.{{ latest_name }}_key');
    columns_sql TEXT;
    v_columns_sql TEXT;
    key_match_sql TEXT;
    n BIGINT;
BEGIN
    SELECT array_agg(pipeline_run_id) INTO dead_runs FROM {{ runs }}
    WHERE dag_name = '{{ params.dag_schema }}' AND version_table_name = '{{ params.version_table_name }}'
      AND finished_at IS NULL
      AND started_at < (now() AT TIME ZONE 'UTC') - make_interval(hours => {{ params.max_age_hours | default(0) }})
      {% if params.run_ids is defined and params.run_ids is not none -%}
      AND pipeline_run_id = ANY(ARRAY[{{ (params.run_ids | map('int') | list) | join(', ') or 'NULL' }}]::INT[])
      {% endif -%};
    IF dead_runs IS NULL THEN
        RETURN;
    END IF;
    RAISE NOTICE '{{ versioned_schema }}.{{ params.version_table_name }}: % unfinished run(s) to reconcile', cardinality(dead_runs);

    IF latest IS NOT NULL THEN
        IF key_index IS NULL THEN
            RAISE EXCEPTION '{{ versioned_schema }}.{{ latest_name }} has no {{ latest_name }}_key index';
        END IF;
        SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position),
               string_agg('v.' || quote_ident(column_name), ', ' ORDER BY ordinal_position)
        INTO columns_sql, v_columns_sql
        FROM information_schema.columns
        WHERE table_schema = '{{ versioned_schema }}' AND table_name = '{{ latest_name }}';

        -- The key columns come from the unique index that latest.sql upserts on.
        SELECT string_agg(format('v.%1$I IS NOT DISTINCT FROM d.%1$I', a.attname), ' AND ' ORDER BY k.ord)
        INTO key_match_sql
        FROM pg_index i
        CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
        WHERE i.indexrelid = key_index;

        DROP TABLE IF EXISTS _dead_latest_rows;
        EXECUTE format('CREATE TEMP TABLE _dead_latest_rows ON COMMIT DROP AS SELECT * FROM %s WHERE pipeline_run_id = ANY($1)', latest)
            USING dead_runs;
        EXECUTE format('DELETE FROM %s WHERE pipeline_run_id = ANY($1)', latest) USING dead_runs;
        GET DIAGNOSTICS n = ROW_COUNT;
        RAISE NOTICE '{{ versioned_schema }}.{{ latest_name }}: removed % row(s) of unfinished runs', n;

        IF n > 0 THEN
            -- latest.sql (rebuild mode) and clip.sql (step 5) also copy open rows into
            -- the latest table. If you change the open-row filter, change it there too.
            EXECUTE format(
                'INSERT INTO %1$s (%2$s) SELECT %3$s FROM {{ versioned_schema }}.{{ params.version_table_name }} v '
                'WHERE v.report_ts_nominal_end IS NULL AND NOT v.is_deleted '
                'AND EXISTS (SELECT 1 FROM _dead_latest_rows d WHERE %4$s)',
                latest, columns_sql, v_columns_sql, key_match_sql);
            GET DIAGNOSTICS n = ROW_COUNT;
            RAISE NOTICE '{{ versioned_schema }}.{{ latest_name }}: restored % row(s) from the versioned table', n;

            IF to_regclass('{{ update_times }}') IS NOT NULL THEN
                INSERT INTO {{ update_times }} (dag_name, version_table_name, latest_update_time)
                VALUES ('{{ params.dag_schema }}', '{{ params.version_table_name }}', clock_timestamp())
                ON CONFLICT (dag_name, version_table_name) DO UPDATE SET latest_update_time = EXCLUDED.latest_update_time;
            END IF;
        END IF;
    END IF;

    DELETE FROM {{ runs }} WHERE pipeline_run_id = ANY(dead_runs);
END $$;
