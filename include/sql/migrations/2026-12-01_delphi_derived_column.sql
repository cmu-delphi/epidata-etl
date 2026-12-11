-- =============================================================================
-- Add delphi_derived to every versioned table that has fill_method
--
-- delphi_derived (docs/DERIVED.md) marks rows Delphi computed from other rows.
-- It is metadata: not a key, not a value column, and not in metadata_keys, so
-- no metadata-table rebuild is needed. Until fill_method is dropped, both are
-- written. This backfills history from fill_method: 'source' -> FALSE, any
-- other label -> TRUE. Smoothed rows labelled 'source' (e.g. quartz) stay FALSE
-- here; each source's smoothing bookmark corrects its own history.
--
-- Merge order: apply BEFORE deploying code that writes delphi_derived, because
-- ingest-insert.sql names the column.
--
-- ADD COLUMN ... DEFAULT FALSE is instant (no table rewrite); the default is
-- then dropped so a writer that forgets the column fails loudly in the staging
-- table instead of silently stamping FALSE. Only the non-'source' rows are
-- rewritten by the UPDATE. On dev/prod those tables are billions of rows, so
-- run the UPDATE in ctid batches as tools/raw_fixes/2026-10-08_claims_fill_method.py
-- does, instead of this single statement.
--
-- Triggers are disabled so the audit tables do not record this as a new
-- version. The audit tables get the same column and backfill. Partitions are
-- skipped because ALTER on the parent covers them.
--
-- Safe to re-run: ADD COLUMN IF NOT EXISTS, and the UPDATE only touches rows
-- that disagree.
-- =============================================================================

BEGIN;

DO $$
DECLARE
    t record;
BEGIN
    FOR t IN
        SELECT n.nspname AS schema_name, c.relname AS table_name
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'fill_method' AND NOT a.attisdropped
        WHERE n.nspname LIKE '%\_versioned'
          AND c.relkind IN ('r', 'p')
          AND NOT c.relispartition
          AND c.relname NOT LIKE 'metadata\_%'
    LOOP
        EXECUTE format('ALTER TABLE %I.%I DISABLE TRIGGER USER', t.schema_name, t.table_name);
        EXECUTE format('ALTER TABLE %I.%I ADD COLUMN IF NOT EXISTS delphi_derived BOOLEAN DEFAULT FALSE',
                       t.schema_name, t.table_name);
        EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN delphi_derived DROP DEFAULT', t.schema_name, t.table_name);
        EXECUTE format('UPDATE %I.%I SET delphi_derived = TRUE WHERE fill_method <> ''source'' AND delphi_derived IS DISTINCT FROM TRUE',
                       t.schema_name, t.table_name);
        EXECUTE format('ALTER TABLE %I.%I ENABLE TRIGGER USER', t.schema_name, t.table_name);
    END LOOP;
END
$$;

INSERT INTO public.schema_migrations (name) VALUES ('2026-12-01_delphi_derived_column')
ON CONFLICT (name) DO NOTHING;

COMMIT;
