SELECT pg_advisory_xact_lock(hashtext('init_nowcast_registry'));


CREATE SCHEMA IF NOT EXISTS nowcast_registry;

CREATE TABLE IF NOT EXISTS nowcast_registry.model_artifacts (
    run_id           BIGSERIAL    PRIMARY KEY,
    source           TEXT         NOT NULL DEFAULT '',
    signal           TEXT         NOT NULL,
    nowcaster        TEXT         NOT NULL,
    artifact_id      CHAR(16)     NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    obsolete_at      TIMESTAMPTZ,
    train_data_start DATE         NOT NULL,
    train_data_end   DATE         NOT NULL,
    data_hash        CHAR(64)     NOT NULL,
    s3_model_uri     TEXT,
    params           JSONB        NOT NULL,
    geo_types        TEXT[]       NOT NULL,
    UNIQUE (artifact_id, data_hash, train_data_end)
);

-- Serves the config -> artifact_id lookup (nowcaster + signal + exact params);
CREATE INDEX IF NOT EXISTS model_artifacts_config_idx
    ON nowcast_registry.model_artifacts (nowcaster, signal, params);

-- The artifacts that the API serves by default. The nowcast DAGs write it from the
-- `recommended` key of their configs (dags/common/pipeline/nowcast/recommendations.py).
-- A NULL geo_type applies to the geo types that no other row names.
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
