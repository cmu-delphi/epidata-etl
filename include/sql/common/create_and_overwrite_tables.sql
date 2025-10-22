CREATE SCHEMA IF NOT EXISTS {{ params.source }};

{% if params.runtime_environment in ['local', 'development'] %}
    DROP TABLE IF EXISTS {{ params.source }}.{{ params.table_name }};
{% endif %}

CREATE TABLE {{ params.source }}.{{ params.table_name }} (
    {% for key, value in params.columns.items() -%}
        {% if not loop.last -%}
            {{ key }} {{ value }},
        {% else -%}
            {{ key }} {{ value }}
        {% endif -%}
    {% endfor -%}
);
TRUNCATE {{params.source }}.{{ params.table_name }};
