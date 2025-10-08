CREATE SCHEMA IF NOT EXISTS {{ params.source }};


CREATE TABLE {{ params.source }}.{{ params.table_name }} (
    {% for key, value in params.columns.items() -%}
        {% if not loop.last -%}
            {{ key }} {{ value }},
        {% else -%}
            {{ key }} {{ value }}
        {% endif -%}
    {% endfor -%}
);
