-- Replace the rows of the published flash tables with a finished run.
-- The hook runs this file in one transaction, so a reader never sees an empty
-- table or tables from different runs.
-- The published tables are kept and only their rows change, so grants and
-- views on them stay valid. DELETE is used because TRUNCATE is not MVCC-safe.
{% for staging_table, table in params.tables -%}
CREATE TABLE IF NOT EXISTS {{ params.schema }}.{{ table }} (LIKE {{ params.schema }}.{{ staging_table }});
DELETE FROM {{ params.schema }}.{{ table }};
INSERT INTO {{ params.schema }}.{{ table }} SELECT * FROM {{ params.schema }}.{{ staging_table }};
{% endfor -%}
