{% for staging_table, table in params.tables -%}
DROP TABLE IF EXISTS {{ params.schema }}.{{ staging_table }};
{% endfor -%}
