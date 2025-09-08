CREATE SCHEMA IF NOT EXISTS {{ params.source }};


CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.table_name }}_{{ ds_nodash }} (
    {% for key, value in params.columns.items() -%}
        {% if not loop.last -%}
            {{ key }} {{ value }},
        {% else -%}
            {{ key }} {{ value }}
        {% endif -%}
    {% endfor -%}
);
TRUNCATE {{params.source }}.{{ params.table_name }}_{{ ds_nodash }};
