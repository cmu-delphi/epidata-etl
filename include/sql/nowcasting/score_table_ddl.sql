CREATE TABLE IF NOT EXISTS {schema}.{score_table} (
    target          TEXT             NOT NULL,
    origin_date     DATE             NOT NULL,
    target_end_date DATE             NOT NULL,
    horizon         INTEGER          NOT NULL,
    geo_type        TEXT             NOT NULL,
    geo_value       TEXT             NOT NULL,
    wis             DOUBLE PRECISION,
    ae_median       DOUBLE PRECISION,
    l1_calibration  DOUBLE PRECISION,
    rel_wis         DOUBLE PRECISION,
    log_wis         DOUBLE PRECISION,
    rel_log_wis     DOUBLE PRECISION,
    scored_at       TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (target, origin_date, target_end_date, geo_type, geo_value)
);
ALTER TABLE IF EXISTS {schema}.{score_table}
    ADD COLUMN IF NOT EXISTS log_wis     DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS rel_log_wis DOUBLE PRECISION;
