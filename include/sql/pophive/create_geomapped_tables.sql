drop table if exists {{ params.result_table_name }};
create table if not exists {{ params.result_table_name }}(
    {% for key, value in params.result_columns.items() %}
        {% if not loop.last %}
            {{ key }} {{ value }},
        {% else %}
            {{ key }} {{ value }}
        {% endif %}

    {% endfor %}
);
