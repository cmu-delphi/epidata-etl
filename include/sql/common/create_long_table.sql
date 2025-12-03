DROP TABLE IF EXISTS {{ params.pipeline_id }}.{{ params.long_table_name }};

CREATE TABLE IF NOT EXISTS {{ params.pipeline_id }}.{{ params.long_table_name }} (
    signal VARCHAR(255),
    geo_type VARCHAR(255),
    geo_value VARCHAR(255),
    fill_method VARCHAR(255),
    time_value DATE,
    value DOUBLE PRECISION
);
CREATE INDEX IF NOT EXISTS inserting_{{ params.pipeline_id }}_{{ params.long_table_name }} ON {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, time_value, geo_value, fill_method);
