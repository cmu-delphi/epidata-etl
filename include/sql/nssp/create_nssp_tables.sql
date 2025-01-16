CREATE SCHEMA if not exists nssp;


create table if not exists {{ params.table_name }}_{{ ds_nodash }}(
    {% for key, value in params.columns.items() %}
        {% if not loop.last %}
            {{ key }} {{ value }},
        {% else %}
            {{ key }} {{ value }}
        {% endif %}

    {% endfor %}
);