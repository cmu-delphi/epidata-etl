-- This is a set of cleanup steps to normalize the NSSP table.

-- 0. Move the data to the normalized table.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }}_{{ ds_nodash }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }}_{{ ds_nodash }} AS
SELECT * FROM {{ params.source }}.{{ params.from_table_name }}_{{ ds_nodash }};

-- 1. Make sure to zero-pad the FIPs codes.
UPDATE {{ params.source }}.{{ params.to_table_name }}_{{ ds_nodash }} SET fips = LPAD(fips, 5, '0');
-- 2. Rename the columns to the names in the signals_map (names we're already
--    committed to using downstream).
{% for old_name, new_name in params.rename_column_mapping -%}
    ALTER TABLE {{ params.source }}.{{ params.to_table_name }}_{{ ds_nodash }} RENAME COLUMN {{ old_name }} TO {{ new_name }};
{% endfor -%}
-- 3. Filter out rows where all the values are null.
DELETE FROM {{ params.source }}.{{ params.to_table_name }}_{{ ds_nodash }} WHERE
    {% for key in params.columns_to_check -%}
        {% if not loop.last -%}
            {{ key }} IS NULL AND
        {% else -%}
            {{ key }} IS NULL
        {% endif -%}
    {% endfor -%};
-- 4. Wyoming 0s are actually NULLs.
{% for key in params.columns_to_check -%}
    UPDATE {{ params.source }}.{{ params.to_table_name }}_{{ ds_nodash }}
    SET {{ key }} = double precision 'NaN'
    WHERE {{ key }} = 0 and geography = 'Wyoming';
{% endfor -%}
-- 5. TODO: More?