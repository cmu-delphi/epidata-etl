CREATE TABLE IF NOT EXISTS {schema}.null_scores (
    signal               TEXT             NOT NULL,
    report_time          DATE             NOT NULL,
    reference_time      DATE             NOT NULL,
    horizon              INT,
    geo_type             TEXT             NOT NULL,
    geo_value            TEXT             NOT NULL,
    null_wis             DOUBLE PRECISION,
    null_log_wis         DOUBLE PRECISION,
    null_data_available  BOOLEAN,
    scored_at            TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (signal, report_time, reference_time, geo_type, geo_value)
);
ALTER TABLE IF EXISTS {schema}.null_scores
    ADD COLUMN IF NOT EXISTS horizon             INT,
    ADD COLUMN IF NOT EXISTS null_log_wis        DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS null_data_available BOOLEAN;

CREATE TABLE IF NOT EXISTS {schema}.null_fill_forward_scores (
    signal               TEXT             NOT NULL,
    report_time          DATE             NOT NULL,
    reference_time      DATE             NOT NULL,
    horizon              INT,
    geo_type             TEXT             NOT NULL,
    geo_value            TEXT             NOT NULL,
    null_wis             DOUBLE PRECISION,
    null_log_wis         DOUBLE PRECISION,
    null_data_available  BOOLEAN,
    scored_at            TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (signal, report_time, reference_time, geo_type, geo_value)
);
ALTER TABLE IF EXISTS {schema}.null_fill_forward_scores
    ADD COLUMN IF NOT EXISTS horizon             INT,
    ADD COLUMN IF NOT EXISTS null_log_wis        DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS null_data_available BOOLEAN;

-- For each (signal, report_time, geo), the latest reference time with a value
-- in the as-of data, snapped to the anchor day dow. NULL if the lookback
-- window of the null nowcast has no value. The evaluation leaves out keys
-- whose data is older than its latency limit (see scoring_exclusions.py).
CREATE TABLE IF NOT EXISTS {schema}.data_latency (
    dow                    INT   NOT NULL,
    signal                 TEXT  NOT NULL,
    report_time            DATE  NOT NULL,
    geo_type               TEXT  NOT NULL,
    geo_value              TEXT  NOT NULL,
    latest_reference_time  DATE,
    PRIMARY KEY (dow, signal, report_time, geo_type, geo_value)
);
