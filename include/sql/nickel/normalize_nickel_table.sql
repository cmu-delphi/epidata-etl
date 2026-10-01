-- This is a set of cleanup steps to normalize the Nickel table.

-- 0. Move the data to the normalized table.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT * FROM {{ params.source }}.{{ params.from_table_name }};

-- 1. Zero-pad zip codes that lost leading zeros round-tripping through an
-- int64 parquet column upstream. See dags/delphi_nickel/docs/README.md
-- § Data quality.
UPDATE {{ params.source }}.{{ params.to_table_name }}
SET zip = LPAD(zip, 5, '0')
WHERE LENGTH(zip) IN (3, 4);

-- 2. Rename the columns to the names in the signals_map (names we're already
--    committed to using downstream).
-- TODO temporary? should/could rename in source SQL script.
ALTER TABLE {{ params.source }}.{{ params.to_table_name }} RENAME COLUMN reference_date TO time_value;


-- 3. Filter out rows where every key column (state, zip, age_group) is null.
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
    -- Keep only the grouped delphi_* buckets; raw codes are archival. See
    -- dags/delphi_nickel/docs/README.md § encountertype.
    OR encountertype NOT IN {{ params.encountertypes_to_keep }};

-- 5. Filter out rows where reference date is in the future or unrealistically
-- far in the past.
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
    time_value > '{{ params.now }}'::DATE
    OR time_value < '2010-01-01'::DATE;

-- 6. Combine "<1" group with "1-4" group.
-- The "<1" age group can't be reported alone since all patient birthdays are reported as Jan 1.
-- That makes the "<1" group tiny with wide CIs at the beginning of each calendar year.
-- Instead, combine with the larger "1-4" age group to avoid such strong day-of-year effects.
INSERT INTO {{ params.source }}.{{ params.to_table_name }} (
    {% for key_col in params.key_columns -%}
        {{ key_col }},
    {% endfor -%}
    {% for signal_col in params.signal_columns -%}
        {{ signal_col }}{{ "," if not loop.last }}
    {% endfor -%}
)
SELECT
    {% for key_col in params.key_columns -%}
        {% if key_col == 'age_group' -%}
            '0-4',
        {% else -%}
            {{ key_col }},
        {% endif -%}
    {% endfor -%}
    {% for signal_col in params.signal_columns -%}
        SUM({{ signal_col }}) AS {{ signal_col }}{{ "," if not loop.last }}
    {% endfor -%}
FROM {{ params.source }}.{{ params.to_table_name }}
WHERE
    age_group = '<1'
    OR age_group = '1-4'
GROUP BY
    -- Group by all keys *except* `age_group` so that we sum across the two
    -- age groups kept in the WHERE clause
    {% for key_col in params.key_columns -%}
        {% if key_col != 'age_group' -%}
            {% if not loop.last -%}
                {{ key_col }},
            {% else -%}
                {{ key_col }}
            {% endif -%}
        {% endif -%}
    {% endfor -%};
DELETE FROM {{ params.source }}.{{ params.to_table_name }} WHERE
    age_group = '<1'
    OR age_group = '1-4';


-- 7. Add an "All" age row per key, summing every age_group stratum including
-- unknown age (NULL). GROUP BY omits age_group entirely, so NULL-age rows
-- fold into this group instead of forming their own.
INSERT INTO {{ params.source }}.{{ params.to_table_name }} (
    {% for key_col in params.key_columns -%}
        {{ key_col }},
    {% endfor -%}
    {% for signal_col in params.signal_columns -%}
        {{ signal_col }}{{ "," if not loop.last }}
    {% endfor -%}
)
SELECT
    {% for key_col in params.key_columns -%}
        {% if key_col == 'age_group' -%}
            'All',
        {% else -%}
            {{ key_col }},
        {% endif -%}
    {% endfor -%}
    {% for signal_col in params.signal_columns -%}
        SUM({{ signal_col }}) AS {{ signal_col }}{{ "," if not loop.last }}
    {% endfor -%}
FROM {{ params.source }}.{{ params.to_table_name }}
GROUP BY
    {% for key_col in params.key_columns -%}
        {% if key_col != 'age_group' -%}
            {% if not loop.last -%}
                {{ key_col }},
            {% else -%}
                {{ key_col }}
            {% endif -%}
        {% endif -%}
    {% endfor -%};

-- 8. Drop the unknown-age rows -- their counts are already folded into the
-- "All ages" aggregate above, and we don't want to expose an "unknown age"
-- category of its own downstream.
DELETE FROM {{ params.source }}.{{ params.to_table_name }}
    WHERE age_group IS NULL;

-- 9. Replace encountertype column to have better naming
{% for old_val, new_val in params.encountertype_map -%}
    UPDATE {{ params.source }}.{{ params.to_table_name }}
    SET encountertype = REPLACE(encountertype, '{{ old_val }}', '{{ new_val }}')
    WHERE encountertype = '{{ old_val }}';
{% endfor -%};

-- 10. Pivot the encountertype column to create separate columns for each encountertype group and signal
-- Pivot: SUM(CASE ...) collapses one row per encountertype into one wide row.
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
