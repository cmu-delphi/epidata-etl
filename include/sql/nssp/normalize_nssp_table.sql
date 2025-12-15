-- This is a set of cleanup steps to normalize the NSSP table.

-- 0. clear old normalized table
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
-- 1. Move the data to the normalized table; in the process, convert to the correct column types, nulling out non-numeric/date values like "Data Not Available."
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
{% for col in params.text_columns -%}
   {{ col }},
{% endfor -%}
{% for col, col_type in params.convert_columns -%}
    CAST(
        -- the 1 letter case is to avoid filtering out dates, which contain a T
        CASE WHEN {{ col }} ~ '.*[a-z,A-S,Q-Z]{2,}.*' THEN NULL ELSE {{ col }} END AS {{ col_type }}
    ) AS {{ col }}{{ ", " if not loop.last else "" }}
{% endfor -%}
-- week_end contains a T...
FROM {{ params.source }}.{{ params.from_table_name }}
;
-- 1a. If buildnumber is a column, filter to the maximum value
{% if params.includes_buildnumber -%}
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
buildnumber != (SELECT max(buildnumber) FROM {{ params.source }}.{{ params.to_table_name }});
{% endif -%}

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
