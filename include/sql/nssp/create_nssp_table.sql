CREATE TABLE IF NOT EXISTS nssp (
    time_value int,
    signal text,
    geo_type text,
    geo_id text,
    val double precision,
    se double precision,
    sample_size double precision,
    missing_val text,
    missing_se text,
    missing_sample_size text,
    issue int
);