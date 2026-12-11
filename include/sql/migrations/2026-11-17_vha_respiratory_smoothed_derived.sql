-- =============================================================================
-- vha_respiratory mark smoothed case rates delphi_derived
--
-- The cases rate signals (*_per_100k_7dav) are rated from a trailing average of
-- the daily incidence (docs/DERIVED.md). Rows at source-grain geos were stamped
-- FALSE; the new code stamps them TRUE. delphi_derived is an attribute column,
-- so re-ingesting does not rewrite existing rows; this fixes the history.
--
-- Metadata only: delphi_derived is not in metadata_keys, so no metadata rebuild.
-- Triggers are disabled so the audit tables do not log a new version; the audit
-- rows get the same update. Safe to re-run.
-- =============================================================================

DO $$
DECLARE
    t record;
BEGIN
    FOR t IN
        SELECT n.nspname AS schema_name, c.relname AS table_name
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'vha_respiratory_versioned'
          AND c.relkind IN ('r', 'p')
          AND NOT c.relispartition
          AND c.relname NOT LIKE 'metadata\_%'
    LOOP
        EXECUTE format('ALTER TABLE %I.%I DISABLE TRIGGER USER', t.schema_name, t.table_name);
        EXECUTE format($q$UPDATE %I.%I SET delphi_derived = TRUE
                          WHERE signal ~ '_per_100k_7dav$'
                            AND delphi_derived IS DISTINCT FROM TRUE$q$, t.schema_name, t.table_name);
        EXECUTE format('ALTER TABLE %I.%I ENABLE TRIGGER USER', t.schema_name, t.table_name);
    END LOOP;
END
$$;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-17_vha_respiratory_smoothed_derived')
ON CONFLICT (name) DO NOTHING;
