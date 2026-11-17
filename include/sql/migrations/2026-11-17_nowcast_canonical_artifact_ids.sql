-- =============================================================================
-- move nowcast artifacts to canonical artifact IDs
--
-- compute_artifact_id (delphi-api-nowcasters/R/db.R) hashes the params JSON.
-- Before this change, .serialize_params sorted only the top-level keys, in
-- the collation of the locale (en_US.UTF-8 in the image). Thus a config whose
-- nested keys arrived in a different order got a second artifact ID and a
-- second prediction table. A jsonb round trip (for example, through Airflow
-- XCom) changes the key order: the daily autodelphirf NSSP configs have
-- weekday_groups {"wed", "fri"} rows and {"fri", "wed"} rows. The registry
-- matches params with jsonb equality, which ignores key order, so the
-- evaluation DAG saw only one of the two IDs.
--
-- .serialize_params now sorts the keys at all depths in byte order, which
-- also changes the ID of each config with training exclusions (NHSN).
-- This migration computes the new ID of each registry artifact from its stored
-- params, and moves each artifact OLD whose ID changes into its new ID NEW:
--
-- 1. OLD registry rows whose data_hash already exists under NEW map to that row.
-- 2. If NEW has a prediction table, the OLD predictions are copied into it with
--    the mapped run IDs. When both tables have a row with the same primary key,
--    the NEW row stays. The OLD table is then dropped. If NEW has no table, the
--    OLD table and its constraints and indexes are renamed to NEW.
-- 3. The mapped OLD registry rows are deleted, and the other OLD rows get NEW.
--
-- Model cache URIs stay valid: the registry stores the full S3 path, and the
-- cache finds rows by artifact ID. A mapped row with a model cache URI can be
-- the fitting run of other rows, so the migration stops if one exists.
--
-- The new ID reproduces run_nowcast.R: the params are read as jsonlite::fromJSON
-- with simplifyVector = TRUE (length-1 arrays become scalars), except
-- exclusions (simplifyVector = FALSE) and exogenous_signals (always an array).
-- digest::digest hashes the R serialization of the string (see
-- pg_temp.artifact_id).
--
-- Params are ASCII (see nowcast/AGENTS.md); the R serialization of a string
-- depends on its encoding.
--
-- The DELETE in step 3 sets session_replication_role = replica, which needs
-- superuser (or, from PostgreSQL 15, GRANT SET ON PARAMETER). Each prediction
-- table has a foreign key to the registry without an index on run_id, so the
-- foreign key check scans all prediction tables once per deleted row. Only the
-- OLD tables referenced the deleted rows, and step 2 removes those references.
--
-- Apply after 2026-11-16_nowcast_registry_finished_at.
-- Pause the nowcast and nowcast backfill DAGs of all pipelines, and deploy
-- the nowcast image with the new .serialize_params first. To do a dry run,
-- replace the COMMIT at the end with ROLLBACK; the NOTICEs list each move.
-- No metadata rebuild is needed. Safe to re-run: when all IDs are canonical,
-- nothing moves.
-- =============================================================================

BEGIN;

-- jsonlite::toJSON(auto_unbox = TRUE) of the R value that jsonlite::fromJSON
-- gives for value. With unbox, length-1 arrays of scalars become scalars.
CREATE FUNCTION pg_temp.r_json(value JSONB, unbox BOOLEAN) RETURNS TEXT
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF jsonb_typeof(value) = 'object' THEN
        RETURN '{' || coalesce((
            SELECT string_agg(to_jsonb(entry.key)::text || ':' || pg_temp.r_json(entry.value, unbox), ','
                              ORDER BY entry.key COLLATE "C")
            FROM jsonb_each(value) AS entry
        ), '') || '}';
    END IF;
    IF jsonb_typeof(value) = 'array' THEN
        IF unbox AND jsonb_array_length(value) = 1 AND jsonb_typeof(value -> 0) NOT IN ('object', 'array') THEN
            RETURN pg_temp.r_json(value -> 0, unbox);
        END IF;
        RETURN '[' || coalesce((
            SELECT string_agg(pg_temp.r_json(element.value, unbox), ',' ORDER BY element.ordinality)
            FROM jsonb_array_elements(value) WITH ORDINALITY AS element (value, ordinality)
        ), '') || ']';
    END IF;
    RETURN value::text;
END $$;

-- .serialize_params of the params that run_nowcast.R built for these stored params.
CREATE FUNCTION pg_temp.serialize_params(params JSONB) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT '{' || coalesce(string_agg(
        to_jsonb(entry.key)::text || ':' || CASE entry.key
            WHEN 'exclusions' THEN pg_temp.r_json(entry.value, false)
            WHEN 'exogenous_signals' THEN pg_temp.r_json(
                CASE WHEN jsonb_typeof(entry.value) = 'array' THEN entry.value ELSE jsonb_build_array(entry.value) END,
                false
            )
            ELSE pg_temp.r_json(entry.value, true)
        END,
        ',' ORDER BY entry.key COLLATE "C"
    ), '') || '}'
    FROM jsonb_each(params) AS entry
$$;

-- compute_artifact_id: the first 16 hex characters of digest::digest(combined, algo = "sha256").
-- digest hashes serialize(combined) without its 23-byte header: a character
-- vector of length 1, then the flags of an ASCII string, the length, and the bytes.
CREATE FUNCTION pg_temp.artifact_id(nowcaster TEXT, signal TEXT, params JSONB) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT left(encode(sha256(
        '\x000000100000000100040009'::bytea || int4send(octet_length(combined)) || combined
    ), 'hex'), 16)
    FROM (SELECT convert_to(nowcaster || '|' || signal || '|' || pg_temp.serialize_params(params), 'UTF8') AS combined)
        AS strings
$$;

DO $$
DECLARE
    ambiguous TEXT[];
    move RECORD;
    prediction_schema TEXT;
    old_name TEXT;
    new_name TEXT;
    mapped BIGINT;
    old_predictions BIGINT;
    copied BIGINT;
    relabeled BIGINT;
    renamed_object TEXT;
BEGIN
    SELECT array_agg(artifact_id) INTO ambiguous
    FROM (
        SELECT artifact_id FROM nowcast_registry.model_artifacts
        GROUP BY artifact_id HAVING count(DISTINCT (nowcaster, signal, params)) > 1
    ) AS artifacts;
    IF ambiguous IS NOT NULL THEN
        RAISE EXCEPTION 'Artifact IDs with more than one (nowcaster, signal, params): %', ambiguous;
    END IF;

    FOR move IN
        SELECT * FROM (
            SELECT DISTINCT ON (artifact_id)
                   artifact_id AS old_id, nowcaster, signal, pg_temp.artifact_id(nowcaster, signal, params) AS new_id
            FROM nowcast_registry.model_artifacts
            ORDER BY artifact_id
        ) AS artifacts
        WHERE old_id <> new_id
        ORDER BY nowcaster, signal, old_id
    LOOP
        old_name := move.nowcaster || '_' || move.old_id;
        new_name := move.nowcaster || '_' || move.new_id;

        CREATE TEMP TABLE run_map ON COMMIT DROP AS
        SELECT old_rows.run_id AS old_run_id, new_rows.run_id AS new_run_id, old_rows.s3_model_uri AS old_s3_model_uri
        FROM nowcast_registry.model_artifacts AS old_rows
        JOIN nowcast_registry.model_artifacts AS new_rows
            ON new_rows.artifact_id = move.new_id AND new_rows.data_hash = old_rows.data_hash
        WHERE old_rows.artifact_id = move.old_id;
        GET DIAGNOSTICS mapped = ROW_COUNT;
        IF EXISTS (SELECT 1 FROM run_map WHERE old_s3_model_uri IS NOT NULL) THEN
            RAISE EXCEPTION '% -> %: registry rows to delete have model cache URIs', move.old_id, move.new_id;
        END IF;
        RAISE NOTICE '%/% % -> %: % mapped runs', move.nowcaster, move.signal, move.old_id, move.new_id, mapped;

        -- The registry does not record the schema, so a copy of the table in a second schema also belongs to OLD.
        FOR prediction_schema IN
            SELECT table_schema FROM information_schema.tables
            WHERE table_name = old_name AND table_schema LIKE '%\_nowcasts'
            ORDER BY table_schema
        LOOP
            EXECUTE format('SELECT count(*) FROM %I.%I', prediction_schema, old_name) INTO old_predictions;
            IF to_regclass(format('%I.%I', prediction_schema, new_name)) IS NOT NULL THEN
                EXECUTE format(
                    'INSERT INTO %1$I.%3$I
                         (run_id, report_time, reference_time, horizon, geo_type, geo_value, signal,
                          output_type, output_type_id, value)
                     SELECT coalesce(run_map.new_run_id, old_predictions.run_id), old_predictions.report_time,
                            old_predictions.reference_time, old_predictions.horizon, old_predictions.geo_type,
                            old_predictions.geo_value, old_predictions.signal, old_predictions.output_type,
                            old_predictions.output_type_id, old_predictions.value
                     FROM %1$I.%2$I AS old_predictions
                     LEFT JOIN run_map ON run_map.old_run_id = old_predictions.run_id
                     ON CONFLICT DO NOTHING',
                    prediction_schema, old_name, new_name
                );
                GET DIAGNOSTICS copied = ROW_COUNT;
                EXECUTE format('DROP TABLE %I.%I', prediction_schema, old_name);
                RAISE NOTICE '  %: copied % of % predictions', prediction_schema, copied, old_predictions;
            ELSE
                EXECUTE format('ALTER TABLE %I.%I RENAME TO %I', prediction_schema, old_name, new_name);
                FOR renamed_object IN
                    SELECT conname FROM pg_constraint
                    WHERE conrelid = format('%I.%I', prediction_schema, new_name)::regclass
                      AND starts_with(conname, old_name)
                LOOP
                    EXECUTE format('ALTER TABLE %I.%I RENAME CONSTRAINT %I TO %I', prediction_schema, new_name,
                                   renamed_object, new_name || substr(renamed_object, length(old_name) + 1));
                END LOOP;
                FOR renamed_object IN
                    SELECT indexname FROM pg_indexes
                    WHERE schemaname = prediction_schema AND tablename = new_name AND starts_with(indexname, old_name)
                LOOP
                    EXECUTE format('ALTER INDEX %I.%I RENAME TO %I', prediction_schema, renamed_object,
                                   new_name || substr(renamed_object, length(old_name) + 1));
                END LOOP;
                RAISE NOTICE '  %: renamed table with % predictions', prediction_schema, old_predictions;
            END IF;
        END LOOP;

        PERFORM set_config('session_replication_role', 'replica', true);
        DELETE FROM nowcast_registry.model_artifacts WHERE run_id IN (SELECT old_run_id FROM run_map);
        PERFORM set_config('session_replication_role', 'origin', true);
        UPDATE nowcast_registry.model_artifacts SET artifact_id = move.new_id WHERE artifact_id = move.old_id;
        GET DIAGNOSTICS relabeled = ROW_COUNT;
        RAISE NOTICE '  registry: deleted % rows, relabeled % rows', mapped, relabeled;
        DROP TABLE run_map;
    END LOOP;
END $$;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_nowcast_canonical_artifact_ids')
ON CONFLICT (name) DO NOTHING;

COMMIT;
