-- Replace the published flash tables with a finished run.
-- The hook runs this file in one transaction, so a reader never sees a
-- missing table or tables from different runs.
{% for staging_table, table in params.tables -%}
DROP TABLE IF EXISTS {{ params.schema }}.{{ table }};
ALTER TABLE {{ params.schema }}.{{ staging_table }} RENAME TO {{ table }};
{% endfor -%}
