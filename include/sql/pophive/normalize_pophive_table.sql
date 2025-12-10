-- This is a set of cleanup steps to normalize the NSSP table.
-- Temp

-- 0. Move the data to the normalized table.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT * FROM {{ params.source }}.{{ params.from_table_name }};

-- 1. Make sure to zero-pad the FIPs codes.
UPDATE {{ params.source }}.{{ params.to_table_name }} SET geography = LPAD(geography, 2, '0');
-- 2. Rename the columns to the names in the signals_map (names we're alreadycommitted to using downstream).
{% for old_name, new_name in params.rename_column_mapping -%}
    ALTER TABLE {{ params.source }}.{{ params.to_table_name }} RENAME COLUMN {{ old_name }} TO {{ new_name }};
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
-- 4. Replace 'NA' with NULL in all columns to check.
{% for key in params.columns_to_check -%}
    UPDATE {{ params.source }}.{{ params.to_table_name }}
    SET {{ key }} = REPLACE({{ key }}, 'NA', NULL)
    WHERE {{ key }} = 'NA';
{% endfor -%}

-- 5. Convert integer columns to integer type.
{% for key in params.int_columns -%}
    ALTER TABLE {{ params.source }}.{{ params.to_table_name }}
    ALTER COLUMN {{ key }} TYPE INTEGER USING {{ key }}::INTEGER;
{% endfor -%}

-- 6. Convert float columns to double precision type.
{% for key in params.float_columns -%}
    ALTER TABLE {{ params.source }}.{{ params.to_table_name }}
    ALTER COLUMN {{ key }} TYPE DOUBLE PRECISION USING {{ key }}::DOUBLE PRECISION;
{% endfor -%}

-- 7. TODO: More?