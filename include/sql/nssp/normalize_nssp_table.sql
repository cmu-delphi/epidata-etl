-- This is a set of cleanup steps to normalize the NSSP table.

-- Clear old normalized table.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};

-- Move the data to the normalized table; in the process, convert to the correct
-- column types, nulling out non-numeric/date values like "Data Not Available."
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
{% for col in params.text_columns -%}
{{ col }},
{% endfor -%}
{% for col, col_type in params.convert_columns -%}
CAST(
    -- Detect non-numeric strings with at least 2 letters
    CASE WHEN {{ col }} ~ '.*[a-z,A-S,Q-Z]{2,}.*' THEN NULL ELSE {{ col }} END AS {{ col_type }}
) AS {{ col }}{{ ", " if not loop.last else "" }}
{% endfor -%}
-- week_end contains a T...
FROM {{ params.source }}.{{ params.from_table_name }};

-- If buildnumber is a column, filter to the maximum value
{% if params.includes_buildnumber -%}
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
buildnumber != (SELECT max(buildnumber) FROM {{ params.source }}.{{ params.to_table_name }}  );
{% endif -%}

-- Fix FIPS codes.
-- 1. Once (Github Parquet 2025-11-19) had strings like '1,001' and '56,025' in
--    the field, so remove commas.
UPDATE {{ params.source }}.{{ params.to_table_name }} SET fips = REPLACE(fips, ',', '');
-- 2. Ensure all FIPS codes are 5 characters long by left-padding with zeros.
UPDATE {{ params.source }}.{{ params.to_table_name }} SET fips = LPAD(fips, 5, '0');

-- Filter out rows where all the values are null.
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
{% for key in params.raw_value_columns -%}
    {{ key }} IS NULL {{ " AND " if not loop.last else "" }}
{% endfor -%};

-- Wyoming 0s are actually NULLs.
{% for key in params.raw_value_columns -%}
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET {{ key }} = double precision 'NaN'
WHERE {{ key }} = 0 and geography = 'Wyoming';
{% endfor -%}

-- Rename the columns to the names in the signals_map (names we're already
-- committed to using downstream).
{% for old_name, new_name in params.rename_column_mapping -%}
ALTER TABLE {{ params.source }}.{{ params.to_table_name }} RENAME COLUMN {{ old_name }} TO {{ new_name }};
{% endfor -%}
