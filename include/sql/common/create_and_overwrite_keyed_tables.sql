CREATE SCHEMA IF NOT EXISTS {{ params.source }};


CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.table_name }}(
    {% for key, value in params.columns.items() %}
        {{ key }} {{ value }},
    {% endfor %}
    PRIMARY KEY(
    {% for key in params.key_columns %}
        {% if not loop.last %}
            {{ key }},
        {% else %}
            {{ key }}
        {% endif %}
    {% endfor %}
    )
);
TRUNCATE {{params.source }}.{{ params.table_name }};
