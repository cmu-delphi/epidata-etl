-- This is a set of cleanup steps to normalize the Pophive table.

-- 0. Move the data to the normalized table. ORDER BY ctid forces the new
-- heap into the load table's row order (the source file order from COPY), so
-- the dedup in step 1b can trust this table's ctid. Without it a parallel CTAS
-- may emit rows out of order, making the keep-last dedup pick the wrong row.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT * FROM {{ params.source }}.{{ params.from_table_name }} ORDER BY ctid;

-- 1. Rename the columns to the names in the signals_map (names we're already
-- committed to using downstream).
{% for old_name, new_name in params.rename_column_mapping -%}
ALTER TABLE {{ params.source }}.{{ params.to_table_name }} RENAME COLUMN {{ old_name }} TO {{ new_name }};
{% endfor -%}

-- 1b. Deduplicate rows that share a normalized key. Upstream occasionally
-- concatenates two overlapping revisions of the same series into one file,
-- yielding duplicate keys with conflicting values that break the long-table
-- PK. Keep the last occurrence in source row order (highest ctid): the later
-- row is the current revision — across files with conflicts it matches the
-- next published snapshot ~89% of the time, vs the first (week-shifted, stale)
-- row. Must run before any UPDATE below, since row rewrites can reorder ctid.
DELETE FROM {{ params.source }}.{{ params.to_table_name }} a
USING {{ params.source }}.{{ params.to_table_name }} b
WHERE a.ctid < b.ctid
{% for key in params.key_columns -%}
    AND a.{{ key }} = b.{{ key }}
{% endfor -%};

-- 2. Make sure to zero-pad the FIPs codes.
UPDATE {{ params.source }}.{{ params.to_table_name }} SET geography = LPAD(geography, 2, '0');

-- 3. Replace 'NA' with NULL in all columns to check.
{% for key in params.columns_to_check -%}
    UPDATE {{ params.source }}.{{ params.to_table_name }}
    SET {{ key }} = REPLACE({{ key }}, 'NA', NULL)
    WHERE {{ key }} = 'NA';
{% endfor -%}
-- 3. Filter out rows where all the values are null.
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
    {% for key in params.columns_to_check -%}
        {% if not loop.last -%}
            {{ key }} IS NULL AND
        {% else -%}
            {{ key }} IS NULL
        {% endif -%}
    {% endfor -%};
-- 4. Convert the date column to date type.
ALTER TABLE {{ params.source }}.{{ params.to_table_name }}
ALTER COLUMN {{ params.date_column }} TYPE DATE USING {{ params.date_column }}::DATE;

-- 5. Replace age column to have better naming
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET age_group = CASE age_group
{% for old_name, new_name in params.age_groups_mapping -%}
    WHEN '{{ old_name }}' THEN '{{ new_name }}'
{% endfor -%}
    ELSE age_group
END;

-- 6. Convert signal columns to double precision type.
{% for key in params.columns_to_check -%}
    ALTER TABLE {{ params.source }}.{{ params.to_table_name }}
    ALTER COLUMN {{ key }} TYPE DOUBLE PRECISION USING {{ key }}::DOUBLE PRECISION;
{% endfor -%}
