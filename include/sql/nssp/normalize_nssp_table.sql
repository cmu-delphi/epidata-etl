-- This is a set of cleanup steps to normalize the NSSP table.

-- 0. Move the data to the normalized table.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
-- 1. Only move the data with the latest buildnumber (we already have recorded previous ones)
SELECT DISTINCT ON (
{% for key_col in params.key_columns -%}
    {{ key_col }}{{ ", " if not loop.last else "" }}
{% endfor -%}
)
-- 2. make sure the data columns have missingness handled correctly; any string containing a letter
-- such as "Data Not Available" is a NULL
{% for col, col_type in params.convert_columns -%}
    CAST(regexp_replace({{ col }}, ".*[a-z,A-Z].*") AS {{ col_type }}){{ ", " if not loop.last else "" }}
{% endfor -%}
-- 2. make sure the data columns have missingness handled correctly "Data Not Available" is a NULL, not something to turn the whole collection into a string
FROM {{ params.source }}.{{ params.from_table_name }}
-- 1. needed to get the latest buildnumber rather than a random one
ORDER BY
{% for key_col in params.key_columns -%}
    {{ key_col }},
{% endfor -%}
buildnumber
DESC;

-- 2. Make sure to zero-pad the FIPs codes.
UPDATE {{ params.source }}.{{ params.to_table_name }} SET fips = LPAD(fips, 5, '0');
-- 3. Rename the columns to the names in the signals_map (names we're already
--    committed to using downstream).
{% for old_name, new_name in params.rename_column_mapping -%}
    ALTER TABLE {{ params.source }}.{{ params.to_table_name }} RENAME COLUMN {{ old_name }} TO {{ new_name }};
{% endfor -%}
-- 4. Filter out rows where all the values are null.
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
    {% for key in params.columns_to_check -%}
        {% if not loop.last -%}
            {{ key }} IS NULL AND
        {% else -%}
            {{ key }} IS NULL
        {% endif -%}
    {% endfor -%};
-- 5. Wyoming 0s are actually NULLs.
{% for key in params.columns_to_check -%}
    UPDATE {{ params.source }}.{{ params.to_table_name }}
    SET {{ key }} = double precision 'NaN'
    WHERE {{ key }} = 0 and geography = 'Wyoming';
{% endfor -%}
-- 6. TODO: More?
