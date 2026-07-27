CREATE TABLE IF NOT EXISTS {schema}.null_scores (
    target               TEXT             NOT NULL,
    origin_date          DATE             NOT NULL,
    target_end_date      DATE             NOT NULL,
    horizon              INT,
    geo_type             TEXT             NOT NULL,
    geo_value            TEXT             NOT NULL,
    null_wis             DOUBLE PRECISION,
    null_log_wis         DOUBLE PRECISION,
    null_data_available  BOOLEAN,
    scored_at            TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (target, origin_date, target_end_date, geo_type, geo_value)
);
ALTER TABLE IF EXISTS {schema}.null_scores
    ADD COLUMN IF NOT EXISTS horizon             INT,
    ADD COLUMN IF NOT EXISTS null_log_wis        DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS null_data_available BOOLEAN;

CREATE TABLE IF NOT EXISTS {schema}.null_fill_forward_scores (
    target               TEXT             NOT NULL,
    origin_date          DATE             NOT NULL,
    target_end_date      DATE             NOT NULL,
    horizon              INT,
    geo_type             TEXT             NOT NULL,
    geo_value            TEXT             NOT NULL,
    null_wis             DOUBLE PRECISION,
    null_log_wis         DOUBLE PRECISION,
    null_data_available  BOOLEAN,
    scored_at            TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (target, origin_date, target_end_date, geo_type, geo_value)
);
ALTER TABLE IF EXISTS {schema}.null_fill_forward_scores
    ADD COLUMN IF NOT EXISTS horizon             INT,
    ADD COLUMN IF NOT EXISTS null_log_wis        DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS null_data_available BOOLEAN;
