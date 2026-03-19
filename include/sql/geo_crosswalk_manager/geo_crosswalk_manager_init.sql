-- During testing you will want this, if you change schema of the tables below.
{% if params.clear_existing_tables %}
DROP SCHEMA IF EXISTS {{ params.schema_name }} CASCADE;
{% endif %}
-- Schema
CREATE SCHEMA IF NOT EXISTS {{ params.schema_name }};
-- Versioned table
-- This is the table that contains the crosswalk data. It is versioned so that
-- we can track changes to the crosswalk over time.
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_versions (
    version_id integer PRIMARY KEY, -- e.g. "20230102"
    source_file VARCHAR(255),
    source_file_etag VARCHAR(255),
    created_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
-- Core crosswalk data (one row per zip-county combo per version)
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_data (
    version_id integer NOT NULL REFERENCES {{ params.schema_name }}.crosswalk_versions(version_id),
    {% for geo_col, col_type in params.geo_cols.items() -%}
      {{ geo_col }} {{ col_type }},
    {% endfor -%}
    population BIGINT NOT NULL
);
