CREATE TABLE IF NOT EXISTS {schema}.{score_table} (
    signal          TEXT             NOT NULL,
    report_time     DATE             NOT NULL,
    reference_time DATE             NOT NULL,
    horizon         INTEGER          NOT NULL,
    geo_type        TEXT             NOT NULL,
    geo_value       TEXT             NOT NULL,
    wis             DOUBLE PRECISION,
    ae_median       DOUBLE PRECISION,
    l1_calibration  DOUBLE PRECISION,
    log_wis         DOUBLE PRECISION,
    scored_at       TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (signal, report_time, reference_time, geo_type, geo_value)
);
ALTER TABLE IF EXISTS {schema}.{score_table}
    ADD COLUMN IF NOT EXISTS log_wis DOUBLE PRECISION;
