SELECT pg_advisory_xact_lock(hashtext('init_nowcast_registry'));


CREATE SCHEMA IF NOT EXISTS nowcast_registry;

CREATE TABLE IF NOT EXISTS nowcast_registry.model_artifacts (
    run_id           BIGSERIAL    PRIMARY KEY,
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
    UNIQUE (artifact_id, data_hash)
);
