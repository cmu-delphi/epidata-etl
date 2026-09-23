-- Normalize NNDSS table: convert MMWR year+week to YYYYWW format, drop region
-- aggregates, excluded locations, and all-null rows, and cast/rename columns.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    states,
    label,
    location1,
    -- Convert year YYYY and week W to YYYYWW integer (zero-pad week to 2 digits)
    CAST(CONCAT(CAST(year AS TEXT), LPAD(CAST(week AS TEXT), 2, '0')) AS INTEGER) AS time_value,
    {% for col in params.value_columns -%}
    {{ col }}{{ ", " if not loop.last else "" }}
    {% endfor -%}
FROM {{ params.source }}.{{ params.from_table_name }}
WHERE location2 IS NULL  -- Exclude region aggregates
  AND LOWER(states) NOT IN {{ params.excluded_locations }}  -- Exclude non-state locations
  AND year IS NOT NULL
  AND week IS NOT NULL;

-- Filter out rows where all value columns are null
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
{% for key in params.value_columns -%}
    {{ key }} IS NULL {{ " AND " if not loop.last else "" }}
{% endfor -%};

-- Cast and rename columns to internal names.
{% for old_name, col_type, new_name in params.rename_column_mapping -%}
ALTER TABLE {{ params.source }}.{{ params.to_table_name }} ALTER COLUMN {{ old_name }} TYPE {{ col_type }} USING {{ old_name }}::{{ col_type }};
ALTER TABLE {{ params.source }}.{{ params.to_table_name }} RENAME COLUMN {{ old_name }} TO {{ new_name }};
{% endfor -%}