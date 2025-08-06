CREATE SCHEMA if not exists {{ params.source }};


create table if not exists {{ params.source }}.{{ params.table_name }}_{{ ds_nodash }} (
    {% for key, value in params.columns.items() %}
        {% if not loop.last %}
            {{ key }} {{ value }},
        {% else %}
            {{ key }} {{ value }}
        {% endif %}

    {% endfor %}
);