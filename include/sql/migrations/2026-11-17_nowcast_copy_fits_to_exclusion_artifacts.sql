-- =============================================================================
-- copy nowcast fits without training exclusions to the artifacts with exclusions
--
-- The NSSP and NHSN nowcast DAGs pass the training exclusions of their
-- pipeline to run_nowcast.R (TRAINING_EXCLUSIONS in
-- dags/delphi_{nssp,nhsn}/utils/constants.py). Before, the NSSP DAGs and the
-- NHSN evaluation DAGs (now removed) ran without exclusions. The exclusions
-- are part of the artifact ID, so each of these configs gets a new artifact
-- without predictions, and the backfill would fit all report dates again.
--
-- An exclusion removes rows by time_value, and run_nowcast.R reads only
-- time_value <= report date. For a report date before the earliest exclusion
-- start, the exclusions thus remove nothing: the training data, data_hash, and
-- fit are the same as without exclusions. For each artifact OLD of a source
-- below with exclusions = [], this migration:
--
-- 1. Computes the ID NEW of the same params with the exclusions of the source.
-- 2. Copies each finished OLD registry row with train_data_end before the
--    earliest exclusion start to NEW, with the same data_hash, train_data_end,
--    finished_at and s3_model_uri. The model cache of a copy is the cache of the
--    original, which was fit on the same data. A copy without s3_model_uri
--    would make a later delphirf run wait for a fit that never starts.
-- 3. Creates the NEW prediction table as register_artifact does, and copies
--    the predictions of the copied rows, with the run IDs of the copies.
--
-- OLD stays unchanged. Registry rows and predictions that NEW already has stay.
-- The exclusions below must equal registry_params(config, dow, TRAINING_EXCLUSIONS)
-- ["exclusions"] (dags/common/pipeline/nowcast/registry.py) for each source.
-- The artifact ID functions are those of 2026-11-17_nowcast_canonical_artifact_ids.
--
-- Rows are only added, so no superuser is needed.
-- Apply after 2026-11-17_nowcast_canonical_artifact_ids and
-- 2026-11-17_nowcast_registry_key_train_data_end.
-- Pause the nowcast and nowcast backfill DAGs of NSSP and NHSN, and deploy
-- the DAGs with the exclusions first, but do not run them before this
-- migration. To do a dry run, replace the COMMIT at the end with ROLLBACK;
-- the NOTICEs list each copy.
-- No metadata rebuild is needed. Safe to re-run: copies that exist are kept.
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
CREATE FUNCTION pg_temp.artifact_id(nowcaster TEXT, signal TEXT, params JSONB) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT left(encode(sha256(
        '\x000000100000000100040009'::bytea || int4send(octet_length(combined)) || combined
    ), 'hex'), 16)
    FROM (SELECT convert_to(nowcaster || '|' || signal || '|' || pg_temp.serialize_params(params), 'UTF8') AS combined)
        AS strings
$$;

CREATE TEMP TABLE source_exclusions (source TEXT PRIMARY KEY, exclusions JSONB NOT NULL) ON COMMIT DROP;
INSERT INTO source_exclusions VALUES
    ('nssp', '[{"reason": "Government shutdown: CDC stopped publishing data", "start": "2025-09-27", "end": "2025-11-13", "geo_type": {}, "geo_values": {}}]'),
    ('nhsn', '[{"reason": "Government shutdown: CDC stopped publishing data", "start": "2025-09-27", "end": "2025-11-13", "geo_type": {}, "geo_values": {}}, {"reason": "Initial backfill: 4 years of data in one week", "start": "2024-11-20", "end": "2024-11-20", "geo_type": {}, "geo_values": {}}]');

DO $$
DECLARE
    move RECORD;
    new_id TEXT;
    prediction_schema TEXT;
    old_name TEXT;
    new_name TEXT;
    added BIGINT;
    mapped BIGINT;
    copied BIGINT;
BEGIN
    FOR move IN
        SELECT DISTINCT ON (registry.artifact_id)
               registry.artifact_id AS old_id, registry.nowcaster, registry.signal, registry.source,
               registry.params || jsonb_build_object('exclusions', source_exclusions.exclusions) AS new_params,
               (SELECT min((rule ->> 'start')::date) FROM jsonb_array_elements(source_exclusions.exclusions) AS rule)
                   AS cutoff
        FROM nowcast_registry.model_artifacts AS registry
        JOIN source_exclusions ON source_exclusions.source = registry.source
        WHERE registry.params -> 'exclusions' = '[]'::jsonb
        ORDER BY registry.artifact_id
    LOOP
        new_id := pg_temp.artifact_id(move.nowcaster, move.signal, move.new_params);
        old_name := move.nowcaster || '_' || move.old_id;
        new_name := move.nowcaster || '_' || new_id;

        INSERT INTO nowcast_registry.model_artifacts
            (source, signal, nowcaster, artifact_id, created_at, finished_at, obsolete_at, train_data_start,
             train_data_end, data_hash, s3_model_uri, params, geo_types)
        SELECT old_rows.source, old_rows.signal, old_rows.nowcaster, new_id, old_rows.created_at,
               old_rows.finished_at, old_rows.obsolete_at, old_rows.train_data_start, old_rows.train_data_end,
               old_rows.data_hash, old_rows.s3_model_uri, move.new_params, old_rows.geo_types
        FROM nowcast_registry.model_artifacts AS old_rows
        WHERE old_rows.artifact_id = move.old_id
          AND old_rows.finished_at IS NOT NULL
          AND old_rows.train_data_end < move.cutoff
        ON CONFLICT (artifact_id, data_hash, train_data_end) DO NOTHING;
        GET DIAGNOSTICS added = ROW_COUNT;

        CREATE TEMP TABLE run_map ON COMMIT DROP AS
        SELECT old_rows.run_id AS old_run_id, new_rows.run_id AS new_run_id
        FROM nowcast_registry.model_artifacts AS old_rows
        JOIN nowcast_registry.model_artifacts AS new_rows
            ON new_rows.artifact_id = new_id
           AND new_rows.data_hash = old_rows.data_hash
           AND new_rows.train_data_end = old_rows.train_data_end
        WHERE old_rows.artifact_id = move.old_id
          AND old_rows.finished_at IS NOT NULL
          AND old_rows.train_data_end < move.cutoff;
        GET DIAGNOSTICS mapped = ROW_COUNT;
        RAISE NOTICE '%/%/% % -> %: added % registry rows, % runs before %',
            move.source, move.nowcaster, move.signal, move.old_id, new_id, added, mapped, move.cutoff;

        -- The registry does not record the schema, so copy from each schema that has an OLD table.
        FOR prediction_schema IN
            SELECT table_schema FROM information_schema.tables
            WHERE mapped > 0 AND table_name = old_name AND table_schema LIKE '%\_nowcasts'
            ORDER BY table_schema
        LOOP
            -- The same table and index as register_artifact (delphi-api-nowcasters/R/db.R).
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I.%I (
                     run_id          BIGINT           NOT NULL REFERENCES nowcast_registry.model_artifacts (run_id),
                     report_time     DATE             NOT NULL,
                     reference_time  DATE             NOT NULL,
                     horizon         INTEGER          NOT NULL,
                     geo_type        TEXT             NOT NULL,
                     geo_value       TEXT             NOT NULL,
                     signal          TEXT             NOT NULL,
                     output_type     TEXT             NOT NULL,
                     output_type_id  TEXT,
                     value           DOUBLE PRECISION,
                     PRIMARY KEY (report_time, reference_time, geo_type, geo_value, signal, output_type, output_type_id)
                 )',
                prediction_schema, new_name
            );
            EXECUTE format(
                'CREATE INDEX IF NOT EXISTS %I ON %I.%I (geo_type, geo_value, report_time, reference_time)',
                new_name || '_geo_report_time_idx', prediction_schema, new_name
            );
            EXECUTE format(
                'INSERT INTO %1$I.%3$I
                     (run_id, report_time, reference_time, horizon, geo_type, geo_value, signal,
                      output_type, output_type_id, value)
                 SELECT run_map.new_run_id, old_predictions.report_time, old_predictions.reference_time,
                        old_predictions.horizon, old_predictions.geo_type, old_predictions.geo_value,
                        old_predictions.signal, old_predictions.output_type, old_predictions.output_type_id,
                        old_predictions.value
                 FROM %1$I.%2$I AS old_predictions
                 JOIN run_map ON run_map.old_run_id = old_predictions.run_id
                 ON CONFLICT DO NOTHING',
                prediction_schema, old_name, new_name
            );
            GET DIAGNOSTICS copied = ROW_COUNT;
            RAISE NOTICE '  %: copied % predictions', prediction_schema, copied;
        END LOOP;
        DROP TABLE run_map;
    END LOOP;
END $$;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_nowcast_copy_fits_to_exclusion_artifacts')
ON CONFLICT (name) DO NOTHING;

COMMIT;
