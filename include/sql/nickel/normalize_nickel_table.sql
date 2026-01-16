-- This is a set of cleanup steps to normalize the Nickel table.

-- 0. Move the data to the normalized table.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT * FROM {{ params.source }}.{{ params.from_table_name }};

-- 1. Zero-pad the zip codes. When zip comes from the `patient` table, they have been censored to only have the first 3 digits. Otherwise, zips seem to be formatted correctly.
UPDATE {{ params.source }}.{{ params.to_table_name }} SET zip = RPAD(zip, 5, '0');

-- 2. Rename the columns to the names in the signals_map (names we're already
--    committed to using downstream).
-- N/A. We will be deriving new signals later, no need to rename now.

-- 3. Filter out rows where all the values are null.
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
    {% for key in params.columns_all_null -%}
        {% if not loop.last -%}
            {{ key }} IS NULL AND
        {% else -%}
            {{ key }} IS NULL
        {% endif -%}
    {% endfor -%};

-- 4. Filter out rows where encounter type will not be used (NULL, OT, etc).
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
    encountertype IS NULL
    -- Drop encountertypes ('OA', 'IS', 'OS', 'IC', 'OT')
    OR encountertype NOT IN {{ params.encountertypes_to_keep }};

-- 5. Filter out rows where reference date is in the future or unrealistically
-- far in the past.
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
    reference_date > {{ params.ds_nodash }}
    OR reference_date < '2010-01-01'::DATE;

-- 6. Jonesboro, Arkansas, is responsible for all NULL state values. Fill in.
UPDATE {{ params.source }}.{{ params.to_table_name }}
    SET state = 'AR'
    WHERE state IS NULL and county = 'CRAIGHEAD' and zip = '72405';

-- XX. TODO: More?
