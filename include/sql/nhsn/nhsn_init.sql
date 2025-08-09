-- During testing you will want this, if you change schema of the tables below.
-- DROP SCHEMA IF EXISTS {{ params.schema_name }} CASCADE;
-- Schema
CREATE SCHEMA IF NOT EXISTS {{ params.schema_name }};

-- Load table
-- This is the raw table that is used to load data from source. We truncate it
-- before each load.
CREATE TABLE IF NOT EXISTS {{ params.schema_name }}.load_table_{{ ds_nodash }} (
    {% for key, value in params.columns.items() %}
        {% if not loop.last %}
            {{ key }} {{ value }},
        {% else %}
            {{ key }} {{ value }}
        {% endif %}

    {% endfor %}
);
