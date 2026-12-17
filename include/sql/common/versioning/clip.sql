-- Roll a versioned table back to its state before the first run with
-- report_ts_nominal >= cutoff, so a backfill can replay those runs.
-- Run by the clip_versioned_table utility DAG; see docs/CLIP_VERSIONS.md.
--
-- Steps, all in one transaction:
-- 1. Rows the clipped runs closed (start < cutoff <= end) are reopened. Their
--    values are untouched by the closing run, so only end, pipeline_run_id and
--    report_ts_actual change: end goes back to NULL, and the other two come from
--    the latest earlier run with report_ts_nominal <= start.
-- 2. Rows the clipped runs created (start >= cutoff) are deleted.
-- 3. Audit rows the clipped runs wrote are deleted.
-- 4. The clipped pipeline_runs rows are deleted.
-- 5. The update_times row is stamped, and the latest table, if there is one, is rebuilt from the open rows, which are now
--    the state before the cutoff. Its upsert cannot undo the clipped runs.
-- The guards raise, rolling everything back, if an assumption fails.
-- With dry_run, it checks the guards and reports counts, but changes nothing.
--
-- Jinja parameters:
--   dag_schema, version_table_name, cutoff (YYYY-MM-DD), dry_run
--   pipeline_run_schema (optional, default versioning)

{% set table = params.dag_schema ~ '_versioned.' ~ params.version_table_name -%}
{% set audit = table ~ '_audit' -%}
{% set runs = (params.pipeline_run_schema | default('versioning')) ~ '.pipeline_runs' -%}
{% set latest_name = 'latest_' ~ params.version_table_name -%}
{% set this_table = "dag_name = '" ~ params.dag_schema ~ "' AND version_table_name = '" ~ params.version_table_name ~ "'" -%}

DO $$
DECLARE
    cutoff CONSTANT TIMESTAMP := '{{ params.cutoff }}';
    dry_run CONSTANT BOOLEAN := {{ 'TRUE' if params.dry_run else 'FALSE' }};
    first_clipped INT;
    part REGCLASS;
    n BIGINT;
    latest_columns TEXT;
BEGIN
    CREATE TEMP TABLE clip_runs ON COMMIT DROP AS
        SELECT pipeline_run_id FROM {{ runs }}
        WHERE {{ this_table }} AND report_ts_nominal >= cutoff;
    SELECT count(*), min(pipeline_run_id) INTO n, first_clipped FROM clip_runs;
    RAISE NOTICE '{{ table }}: % pipeline_runs to clip', n;

    -- Steps 1 and 3 assume every run before the cutoff was ingested before every clipped run.
    IF EXISTS (
        SELECT 1 FROM {{ runs }}
        WHERE {{ this_table }} AND report_ts_nominal < cutoff AND pipeline_run_id > first_clipped
    ) THEN
        RAISE EXCEPTION '{{ table }}: a run before the cutoff was ingested after a clipped run';
    END IF;

    -- Disabling triggers also locks out concurrent writers.
    -- Include the partitions, since the audit triggers are cloned onto each one.
    -- TRIGGER USER, not ALL: the FK system triggers need superuser to disable.
    IF NOT dry_run THEN
        FOR part IN SELECT '{{ table }}'::regclass UNION SELECT relid FROM pg_partition_tree('{{ table }}'::regclass) LOOP
            EXECUTE format('ALTER TABLE %s DISABLE TRIGGER USER', part);
        END LOOP;
    END IF;

    -- 1. Reopen the rows the clipped runs closed. Each version start gets the latest
    -- finished run at or before it. That is the run that wrote the row, except after a
    -- patch or a same-date re-pull, where it can be a neighbouring run.
    CREATE TEMP TABLE clip_restore ON COMMIT DROP AS
    SELECT s.report_ts_nominal_start, r.pipeline_run_id, r.report_ts_actual
    FROM (
        SELECT DISTINCT report_ts_nominal_start FROM {{ table }}
        WHERE report_ts_nominal_start < cutoff AND report_ts_nominal_end >= cutoff
    ) AS s
    LEFT JOIN LATERAL (
        SELECT pipeline_run_id, report_ts_actual FROM {{ runs }}
        WHERE {{ this_table }} AND report_ts_nominal <= s.report_ts_nominal_start AND finished_at IS NOT NULL
        ORDER BY report_ts_nominal DESC, pipeline_run_id DESC
        LIMIT 1
    ) AS r ON TRUE;

    IF EXISTS (SELECT 1 FROM clip_restore WHERE pipeline_run_id IS NULL) THEN
        RAISE EXCEPTION '{{ table }}: a row to reopen has no finished run at or before its version start';
    END IF;

    IF dry_run THEN
        SELECT count(*) INTO n FROM {{ table }}
        WHERE report_ts_nominal_start < cutoff AND report_ts_nominal_end >= cutoff;
    ELSE
        UPDATE {{ table }} AS m
        SET report_ts_nominal_end = NULL,
            pipeline_run_id = r.pipeline_run_id,
            report_ts_actual = r.report_ts_actual
        FROM clip_restore AS r
        WHERE m.report_ts_nominal_start = r.report_ts_nominal_start
          AND m.report_ts_nominal_start < cutoff AND m.report_ts_nominal_end >= cutoff;
        GET DIAGNOSTICS n = ROW_COUNT;
    END IF;
    RAISE NOTICE '{{ table }}: % % rows', CASE WHEN dry_run THEN 'would reopen' ELSE 'reopened' END, n;

    -- 2. Delete the rows the clipped runs created.
    SELECT count(*) INTO n FROM {{ table }}
    WHERE report_ts_nominal_start >= cutoff
      AND pipeline_run_id NOT IN (SELECT pipeline_run_id FROM clip_runs);
    IF n > 0 THEN
        RAISE EXCEPTION '{{ table }}: % rows after the cutoff belong to runs that are not clipped', n;
    END IF;
    IF dry_run THEN
        SELECT count(*) INTO n FROM {{ table }} WHERE report_ts_nominal_start >= cutoff;
    ELSE
        DELETE FROM {{ table }} WHERE report_ts_nominal_start >= cutoff;
        GET DIAGNOSTICS n = ROW_COUNT;
    END IF;
    RAISE NOTICE '{{ table }}: % % rows', CASE WHEN dry_run THEN 'would delete' ELSE 'deleted' END, n;

    -- 3. Delete the audit rows the clipped runs wrote. By the ordering guard, they are the
    -- audit rows from first_clipped on; the range keeps the scan to the end of the pipeline_run_id index.
    IF dry_run THEN
        SELECT count(*) INTO n FROM {{ audit }}
        WHERE pipeline_run_id >= first_clipped AND pipeline_run_id IN (SELECT pipeline_run_id FROM clip_runs);
    ELSE
        DELETE FROM {{ audit }}
        WHERE pipeline_run_id >= first_clipped AND pipeline_run_id IN (SELECT pipeline_run_id FROM clip_runs);
        GET DIAGNOSTICS n = ROW_COUNT;
    END IF;
    RAISE NOTICE '{{ table }}: % % audit rows', CASE WHEN dry_run THEN 'would delete' ELSE 'deleted' END, n;

    IF dry_run THEN
        RAISE NOTICE '{{ table }}: would rebuild the latest table';
        RETURN;
    END IF;

    FOR part IN SELECT '{{ table }}'::regclass UNION SELECT relid FROM pg_partition_tree('{{ table }}'::regclass) LOOP
        EXECUTE format('ALTER TABLE %s ENABLE TRIGGER USER', part);
    END LOOP;

    -- 4. Delete the clipped runs. The FKs, when built, fail here if any row still points at one.
    DELETE FROM {{ runs }} WHERE pipeline_run_id IN (SELECT pipeline_run_id FROM clip_runs);
    GET DIAGNOSTICS n = ROW_COUNT;
    RAISE NOTICE '{{ table }}: deleted % pipeline_runs', n;

    -- 5. Rebuild the latest table. Tables that predate it have none, so skip them.
    -- latest.sql (rebuild mode) and reconcile-dead-runs.sql also copy open rows into
    -- the latest table. If you change the open-row filter, change it there too.
    IF to_regclass('{{ params.dag_schema }}_versioned.{{ latest_name }}') IS NOT NULL THEN
        SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position) INTO latest_columns
        FROM information_schema.columns
        WHERE table_schema = '{{ params.dag_schema }}_versioned' AND table_name = '{{ latest_name }}';

        -- DELETE, not TRUNCATE: TRUNCATE takes an ACCESS EXCLUSIVE lock and blocks readers.
        DELETE FROM {{ params.dag_schema }}_versioned.{{ latest_name }};
        EXECUTE format(
            'INSERT INTO {{ params.dag_schema }}_versioned.{{ latest_name }} (%1$s) SELECT %1$s FROM {{ table }} '
            'WHERE report_ts_nominal_end IS NULL AND NOT is_deleted',
            latest_columns);
        GET DIAGNOSTICS n = ROW_COUNT;
        RAISE NOTICE '{{ table }}: rebuilt the latest table with % rows', n;
    END IF;

    -- The versioned table changed, and so did the latest table if there is one. Tables that
    -- predate update_times have no row to stamp.
    IF to_regclass('{{ runs | replace('.pipeline_runs', '.update_times') }}') IS NOT NULL THEN
        INSERT INTO {{ runs | replace('.pipeline_runs', '.update_times') }}
            (dag_name, version_table_name, archive_update_time, latest_update_time)
        VALUES (
            '{{ params.dag_schema }}', '{{ params.version_table_name }}', clock_timestamp(),
            CASE WHEN to_regclass('{{ params.dag_schema }}_versioned.{{ latest_name }}') IS NOT NULL
                 THEN clock_timestamp() END)
        ON CONFLICT (dag_name, version_table_name) DO UPDATE SET
            archive_update_time = EXCLUDED.archive_update_time,
            latest_update_time = COALESCE(EXCLUDED.latest_update_time, {{ runs | replace('.pipeline_runs', '.update_times') }}.latest_update_time);
    END IF;
END $$;
