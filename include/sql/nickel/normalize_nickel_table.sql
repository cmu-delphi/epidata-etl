-- This is a set of cleanup steps to normalize the Nickel table.

-- 0. Move the data to the normalized table.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT * FROM {{ params.source }}.{{ params.from_table_name }}
-- TODO test code
WHERE reference_date > '2025-10-01'::DATE;

-- 1. Zero-pad the zip codes. When zip comes from the `patient` table, they have been
-- censored to only have the first 3 digits -- right-pad those to a representative
-- ZIP3-area code. Separately, a genuine 5-digit zip starting with '0' (New England,
-- mid-Atlantic, PR/VI) loses that leading zero upstream, where it round-trips through
-- an int64 parquet column -- those land here as a 4-character string and need
-- left-padding to restore the true zip. Length alone distinguishes the two cases:
-- patient-table censoring only ever produces 3 characters, never 4.
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET zip = CASE
    WHEN LENGTH(zip) = 4 THEN LPAD(zip, 5, '0')
    ELSE RPAD(zip, 5, '0')
END;

-- 2. Rename the columns to the names in the signals_map (names we're already
--    committed to using downstream).
-- TODO temporary? should/could rename in source SQL script.
ALTER TABLE {{ params.source }}.{{ params.to_table_name }} RENAME COLUMN reference_date TO time_value;


-- 3. Filter out rows where all the values are null.
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
    {% for key in params.geo_cols -%}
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
    time_value > '{{ params.now }}'::DATE
    OR time_value < '2010-01-01'::DATE;

-- 6. Fill in missing age_group values.
UPDATE {{ params.source }}.{{ params.to_table_name }}
    SET age_group = 'All'
    WHERE age_group IS NULL;

-- 7. Replace encountertype column to have better naming
{% for old_val, new_val in params.encountertype_map -%}
    UPDATE {{ params.source }}.{{ params.to_table_name }}
    SET encountertype = REPLACE(encountertype, '{{ old_val }}', '{{ new_val }}')
    WHERE encountertype = '{{ old_val }}';
{% endfor -%};

-- 8. Pivot the encountertype column to create separate columns for each encountertype group and signal
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }}_pivoted;
CREATE TABLE {{ params.source }}.{{ params.to_table_name }}_pivoted AS
SELECT
    {% for key_col in params.key_columns -%}
        {% if key_col != 'encountertype' -%}
            {{ key_col }},
        {% endif -%}
    {% endfor -%}
    {% for signal_col in params.signal_columns -%}
        {% set outer_loop = loop %}
        {% for encountertype_group in params.encountertype_groups -%}
            {% if loop.last and outer_loop.last -%}
                -- SUM function used here since we're combining some encountertypes
                SUM(CASE WHEN encountertype = '{{ encountertype_group }}' THEN {{ signal_col }} END) AS {{ signal_col }}_{{ encountertype_group }}
            {% else -%}
                SUM(CASE WHEN encountertype = '{{ encountertype_group }}' THEN {{ signal_col }} END) AS {{ signal_col }}_{{ encountertype_group }},
            {% endif -%}
        {% endfor -%}
    {% endfor -%}
FROM {{ params.source }}.{{ params.to_table_name }}
GROUP BY
    {% for key_col in params.key_columns -%}
        {% if key_col != 'encountertype' -%}
            {% if not loop.last -%}
                {{ key_col }},
            {% else -%}
                {{ key_col }}
            {% endif -%}
        {% endif -%}
    {% endfor -%};

DROP TABLE {{ params.source }}.{{ params.to_table_name }};
ALTER TABLE {{ params.source }}.{{ params.to_table_name }}_pivoted RENAME TO {{ params.to_table_name }};

-- 9. Create a smushed version of geo info
-- We need to do this to make our data compatible with the 7-day summing code.
-- 7-day-sum processing only allows 2 specific key columns to be used, geo_value and time_value.
-- So we need to contain all of our geo info in a single column.
ALTER TABLE {{ params.source }}.{{ params.to_table_name }} ADD COLUMN IF NOT EXISTS geo_value TEXT;
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET geo_value = CONCAT_WS(',',
    {% for geo_col in params.geo_cols -%}
        -- Built-in string concatenation functions drop NULLs.
        -- However, sometimes our geo fields are NULL and we need to preserve them.
        -- In that case, replace a true NULL with a string "NULL"
        COALESCE({{ geo_col }}, 'NULL'){{"" if loop.last else "," }}
    {% endfor -%}
);


-- 10. Drop unused geo columns
-- We will be reconstructing these later.
{% for geo_col in params.geo_cols -%}
ALTER TABLE {{ params.source }}.{{ params.to_table_name }} DROP COLUMN IF EXISTS {{ geo_col }};
{% endfor -%}
