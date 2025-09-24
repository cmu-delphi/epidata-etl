drop table if exists {{ params.result_table_name }}_{{ ds_nodash }};
create table if not exists {{ params.result_table_name }}_{{ ds_nodash }}(
    {% for key, value in params.result_columns.items() %}
        {% if not loop.last %}
            {{ key }} {{ value }},
        {% else %}
            {{ key }} {{ value }}
        {% endif %}

    {% endfor %}
);