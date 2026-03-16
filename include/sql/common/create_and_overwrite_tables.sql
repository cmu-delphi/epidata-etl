CREATE SCHEMA IF NOT EXISTS {{ params.source }};

{% if params.runtime_environment in ['local', 'development'] %}
-- You should only see this in local and development environments.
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
    {% if params.primary_keys is defined %}
    , PRIMARY KEY (
    {% for key in params.primary_keys %}
        {{ key }}{% if not loop.last %},{% endif %}
    {% endfor %}
    )
    {% endif %}
    {% if params.unique_set is defined -%}
    , CONSTRAINT {{ params.table_name }}_unq UNIQUE (
    {% for col in params.unique_set %}{{ col }}{{ ", " if not loop.last else "" }}
    {% endfor -%}
    ){% endif -%}
);
