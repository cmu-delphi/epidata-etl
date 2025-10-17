CREATE SCHEMA IF NOT EXISTS {{ params.source }};


CREATE TABLE {% if params.environment in ['local', 'development'] %}IF NOT EXISTS {% endif %}{{ params.source }}.{{ params.table_name }} (
    {% for key, value in params.columns.items() -%}
        {% if not loop.last -%}
            {{ key }} {{ value }},
        {% else -%}
            {{ key }} {{ value }}
        {% endif -%}
    {% endfor -%}
);
TRUNCATE {{params.source }}.{{ params.table_name }};
