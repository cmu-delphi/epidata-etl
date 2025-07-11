-- During testing you will want this, if you change schema of the tables below.
-- DROP SCHEMA IF EXISTS {{ params.schema_name }} CASCADE;
-- Schema
CREATE SCHEMA IF NOT EXISTS {{ params.schema_name }};

-- Load table
-- This is the raw table that is used to load data from source. We truncate it
-- before each load.
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.load_table (
    {% for key, value in params.columns.items() %}
        {% if not loop.last %}
            {{ key }} {{ value }},
        {% else %}
            {{ key }} {{ value }}
        {% endif %}

    {% endfor %}
);


-- TODO: Don't know what versioning is gonna look like, leave out for now.
-- -- Versioned table
-- -- This is the table that contains the crosswalk data. It is versioned so that
-- -- we can track changes to the crosswalk over time.
-- CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.crosswalk_versions (
--     version_id SERIAL PRIMARY KEY,
--     version_name VARCHAR(50) NOT NULL UNIQUE, -- "v2023_q4", etc.
--     source_file VARCHAR(255),
--     source_file_etag VARCHAR(255),
--     created_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
-- );

-- -- Materialized view for "latest"
-- CREATE MATERIALIZED VIEW IF NOT EXISTS {{ params.schema_name }}.crosswalk_latest AS
-- SELECT cd.*
-- FROM {{ params.schema_name }}.crosswalk_data cd
-- JOIN (
--     SELECT version_id, MAX(created_timestamp) AS max_created_timestamp
--     FROM {{ params.schema_name }}.crosswalk_versions
--     GROUP BY version_id
-- ) cv ON cd.version_id = cv.version_id
-- WHERE cv.version_id = cd.version_id;
