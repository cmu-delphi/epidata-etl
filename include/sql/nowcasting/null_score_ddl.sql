CREATE TABLE IF NOT EXISTS {schema}.null_scores (
    target          TEXT             NOT NULL,
    origin_date     DATE             NOT NULL,
    target_end_date DATE             NOT NULL,
    geo_type        TEXT             NOT NULL,
    geo_value       TEXT             NOT NULL,
    null_wis        DOUBLE PRECISION,
    scored_at       TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (target, origin_date, target_end_date, geo_type, geo_value)
);
