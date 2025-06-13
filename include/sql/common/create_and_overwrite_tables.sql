CREATE SCHEMA if not exists {{ params.source }};


create table if not exists {{ params.source }}.{{ params.table_name }}_{{ ds_nodash }}(
    {% for key, value in params.columns.items() %}
        {% if not loop.last %}
            {{ key }} {{ value }},
        {% endif %}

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
TRUNCATE {{params.source }}. {{ params.table_name }}_{{ ds_nodash }};
