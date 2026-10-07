-- Roll a versioned table back to its state before the first run with
-- report_ts_nominal >= cutoff, so a backfill can replay those runs.
-- Run by the clip_versioned_table utility DAG; see docs/CLIP_VERSIONS.md.
--
-- Steps, all in one transaction:
-- 1. Rows the clipped runs closed (start < cutoff <= end) are restored from
--    their latest audit entry written by an earlier run. comments is left as
--    is, since the audit triggers don't record it.
-- 2. Rows the clipped runs created (start >= cutoff) are deleted.
-- 3. Audit rows the clipped runs wrote are deleted.
-- 4. The clipped pipeline_runs rows are deleted.
-- The guards raise, rolling everything back, if an assumption fails.
-- With dry_run, it builds the restore set, checks the guards and reports counts,
-- but changes nothing.
--
-- Jinja parameters:
--   dag_schema, version_table_name, primary_keys, cutoff (YYYY-MM-DD), dry_run
--   pipeline_run_schema (optional, default versioning)

{% set table = params.dag_schema ~ '_versioned.' ~ params.version_table_name -%}
{% set audit = table ~ '_audit' -%}
{% set runs = (params.pipeline_run_schema | default('versioning')) ~ '.pipeline_runs' -%}
{% set join_keys = params.primary_keys + ['report_ts_nominal_start', 'is_deleted'] -%}

DO $$
DECLARE
    cutoff CONSTANT TIMESTAMP := '{{ params.cutoff }}';
    dry_run CONSTANT BOOLEAN := {{ 'TRUE' if params.dry_run else 'FALSE' }};
    part REGCLASS;
    n BIGINT;
    n_reopen BIGINT;
BEGIN
    CREATE TEMP TABLE clip_runs ON COMMIT DROP AS
        SELECT pipeline_run_id
        FROM {{ runs }}
        WHERE dag_name = '{{ params.dag_schema }}'
          AND version_table_name = '{{ params.version_table_name }}'
          AND report_ts_nominal >= cutoff;
    SELECT count(*) INTO n FROM clip_runs;
    RAISE NOTICE '{{ table }}: % pipeline_runs to clip', n;

    -- The restore in step 1 is only right if runs were applied in release-date order around the cutoff.
    IF EXISTS (
        SELECT 1 FROM {{ runs }}
        WHERE dag_name = '{{ params.dag_schema }}'
          AND version_table_name = '{{ params.version_table_name }}'
          AND report_ts_nominal < cutoff
          AND pipeline_run_id > (SELECT min(pipeline_run_id) FROM clip_runs)
    ) THEN
        RAISE EXCEPTION '{{ table }}: a run before the cutoff was ingested after a clipped run';
    END IF;

    -- Disabling triggers also locks out concurrent writers, so the ctids below stay valid.
    -- Include the partitions, since the audit triggers are cloned onto each one.
    -- TRIGGER USER, not ALL: the FK system triggers need superuser to disable.
    IF NOT dry_run THEN
        FOR part IN SELECT '{{ table }}'::regclass UNION SELECT relid FROM pg_partition_tree('{{ table }}'::regclass) LOOP
            EXECUTE format('ALTER TABLE %s DISABLE TRIGGER USER', part);
        END LOOP;
    END IF;

    -- 1. Reopen the rows the clipped runs closed.
    CREATE TEMP TABLE clip_restore ON COMMIT DROP AS
    SELECT DISTINCT ON (m.tableoid, m.ctid)
        m.tableoid AS row_tableoid,
        m.ctid AS row_ctid,
        a.report_ts_nominal_end,
        a.pipeline_run_id,
        a.report_ts_actual
    FROM {{ table }} AS m
    JOIN {{ audit }} AS a USING ({{ join_keys | join(', ') }})
    WHERE m.report_ts_nominal_start < cutoff
      AND m.report_ts_nominal_end >= cutoff
      AND a.pipeline_run_id NOT IN (SELECT pipeline_run_id FROM clip_runs)
    ORDER BY m.tableoid, m.ctid, a.pipeline_run_id DESC;

    SELECT count(*) INTO n_reopen FROM {{ table }}
    WHERE report_ts_nominal_start < cutoff AND report_ts_nominal_end >= cutoff;
    SELECT count(*) INTO n FROM clip_restore;
    IF n <> n_reopen THEN
        RAISE EXCEPTION '{{ table }}: % rows to reopen but % have an earlier audit entry', n_reopen, n;
    END IF;
    IF EXISTS (SELECT 1 FROM clip_restore WHERE report_ts_nominal_end >= cutoff) THEN
        RAISE EXCEPTION '{{ table }}: an earlier audit entry already ends after the cutoff';
    END IF;

    IF NOT dry_run THEN
        UPDATE {{ table }} AS m
        SET report_ts_nominal_end = r.report_ts_nominal_end,
            pipeline_run_id = r.pipeline_run_id,
            report_ts_actual = r.report_ts_actual
        FROM clip_restore AS r
        WHERE m.tableoid = r.row_tableoid AND m.ctid = r.row_ctid;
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

    -- 3. Delete the audit rows the clipped runs wrote.
    IF dry_run THEN
        SELECT count(*) INTO n FROM {{ audit }} WHERE pipeline_run_id IN (SELECT pipeline_run_id FROM clip_runs);
    ELSE
        DELETE FROM {{ audit }} WHERE pipeline_run_id IN (SELECT pipeline_run_id FROM clip_runs);
        GET DIAGNOSTICS n = ROW_COUNT;
    END IF;
    RAISE NOTICE '{{ table }}: % % audit rows', CASE WHEN dry_run THEN 'would delete' ELSE 'deleted' END, n;

    IF dry_run THEN
        RETURN;
    END IF;

    FOR part IN SELECT '{{ table }}'::regclass UNION SELECT relid FROM pg_partition_tree('{{ table }}'::regclass) LOOP
        EXECUTE format('ALTER TABLE %s ENABLE TRIGGER USER', part);
    END LOOP;

    -- 4. Delete the clipped runs. The FKs, when built, fail here if any row still points at one.
    DELETE FROM {{ runs }} WHERE pipeline_run_id IN (SELECT pipeline_run_id FROM clip_runs);
    GET DIAGNOSTICS n = ROW_COUNT;
    RAISE NOTICE '{{ table }}: deleted % pipeline_runs', n;
END $$;
