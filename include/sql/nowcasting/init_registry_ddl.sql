SELECT pg_advisory_xact_lock(hashtext('init_nowcast_registry'));


CREATE SCHEMA IF NOT EXISTS nowcast_registry;

CREATE TABLE IF NOT EXISTS nowcast_registry.model_artifacts (
    run_id           BIGSERIAL    PRIMARY KEY,
    source           TEXT         NOT NULL DEFAULT '',
    signal           TEXT         NOT NULL,
    nowcaster        TEXT         NOT NULL,
    artifact_id      CHAR(16)     NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    obsolete_at      TIMESTAMPTZ,
    train_data_start DATE         NOT NULL,
    train_data_end   DATE         NOT NULL,
    data_hash        CHAR(64)     NOT NULL,
    s3_model_uri     TEXT,
    params           JSONB        NOT NULL,
    geo_types        TEXT[],
    UNIQUE (artifact_id, data_hash)
);

-- Sorted geo types of the run. NULL on rows from before geo groups; these covered
-- every geo type of their configuration.
ALTER TABLE nowcast_registry.model_artifacts ADD COLUMN IF NOT EXISTS geo_types TEXT[];

-- Serves the config -> artifact_id lookup (nowcaster + signal + exact params);
CREATE INDEX IF NOT EXISTS model_artifacts_config_idx
    ON nowcast_registry.model_artifacts (nowcaster, signal, params);
