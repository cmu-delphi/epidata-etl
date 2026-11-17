-- =============================================================================
-- nrevss mark time-window signals delphi_derived
--
-- Our 3-week average (positive_tests_3wav) and the weekly estimates built from
-- it (tests_est, pct_positive_est) are computed by Delphi (docs/DERIVED.md),
-- but were stamped FALSE wherever the geo came from the source. The new code
-- stamps them TRUE. delphi_derived is an attribute column, so re-ingesting does
-- not rewrite existing rows; this fixes the history.
--
-- Metadata only: delphi_derived is not in metadata_keys, so no metadata rebuild.
-- Triggers are disabled so the audit tables do not log a new version; the audit
-- rows get the same update. Safe to re-run. On dev/prod run the UPDATEs in ctid
-- batches (see tools/raw_fixes/2026-10-08_claims_fill_method.py).
-- =============================================================================

DO $$
DECLARE
    t record;
BEGIN
    FOR t IN
        SELECT n.nspname AS schema_name, c.relname AS table_name
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'nrevss_versioned'
          AND c.relkind IN ('r', 'p')
          AND NOT c.relispartition
          AND c.relname NOT LIKE 'metadata\_%'
    LOOP
        EXECUTE format('ALTER TABLE %I.%I DISABLE TRIGGER USER', t.schema_name, t.table_name);
        EXECUTE format($q$UPDATE %I.%I SET delphi_derived = TRUE
                          WHERE signal ~ '_(positive_tests_3wav|tests_est|pct_positive_est)$'
                            AND delphi_derived IS DISTINCT FROM TRUE$q$, t.schema_name, t.table_name);
        EXECUTE format('ALTER TABLE %I.%I ENABLE TRIGGER USER', t.schema_name, t.table_name);
    END LOOP;
END
$$;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_nrevss_smoothed_derived')
ON CONFLICT (name) DO NOTHING;
