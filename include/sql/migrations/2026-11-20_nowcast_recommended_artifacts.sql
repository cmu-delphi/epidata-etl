-- =============================================================================
-- add nowcast_registry.recommended_artifacts
--
-- Before this migration, the API served by default the newest registry row
-- per signal, so the served model changed with the order in which nowcast
-- runs registered. This table holds the artifacts that the API serves by
-- default. The sync_recommendations task of each nowcast DAG writes it from
-- the `recommended` key of the nowcast configs.
--
-- The table stays empty until each nowcast DAG has run once with the new
-- code. Apply before deploying the nowcast DAGs; deploy cast-api after the
-- nowcast DAGs have filled the table.
-- Needs PostgreSQL 15 or later (NULLS NOT DISTINCT).
-- Fresh databases get the table from include/sql/nowcasting/init_registry_ddl.sql.
-- No metadata rebuild is needed. Safe to re-run.
-- =============================================================================

BEGIN;

CREATE TABLE IF NOT EXISTS nowcast_registry.recommended_artifacts (
    source       TEXT      NOT NULL,
    signal       TEXT      NOT NULL,
    nowcaster    TEXT      NOT NULL,
    geo_type     TEXT,
    artifact_id  CHAR(16)  NOT NULL,
    is_default   BOOLEAN   NOT NULL DEFAULT false,
    UNIQUE NULLS NOT DISTINCT (source, signal, nowcaster, geo_type)
);

CREATE UNIQUE INDEX IF NOT EXISTS recommended_artifacts_default_idx
    ON nowcast_registry.recommended_artifacts (source, signal, geo_type) NULLS NOT DISTINCT
    WHERE is_default;

-- Default privileges apply only to tables of the role that set them, which
-- can differ from the role that applies this migration.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cast_api_read') THEN
        GRANT SELECT ON nowcast_registry.recommended_artifacts TO cast_api_read;
    END IF;
END $$;

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-20_nowcast_recommended_artifacts')
ON CONFLICT (name) DO NOTHING;

COMMIT;
