-- This is a set of cleanup steps to normalize the Pophive table.

-- 0. Move the data to the normalized table.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT * FROM {{ params.source }}.{{ params.from_table_name }};

-- 1. Make sure to zero-pad the FIPs codes.
UPDATE {{ params.source }}.{{ params.to_table_name }} SET geography = LPAD(geography, 2, '0');
-- 3. Replace 'NA' with NULL in all columns to check.
{% for key in params.columns_to_check -%}
    UPDATE {{ params.source }}.{{ params.to_table_name }}
    SET {{ key }} = REPLACE({{ key }}, 'NA', NULL)
    WHERE {{ key }} = 'NA';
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
-- 5. Replace age column to have better naming
{% for old_name, new_name in params.age_groups_mapping -%}
    UPDATE {{ params.source }}.{{ params.to_table_name }}
    SET age = REPLACE(age, '{{ old_name }}', '{{ new_name }}')
    WHERE age = '{{ old_name }}';
{% endfor -%}
-- 6. Pivot the age column to create separate columns for each age group and signal
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }}_pivoted;
CREATE TABLE {{ params.source }}.{{ params.to_table_name }}_pivoted AS
SELECT
    {% for key_col in params.key_columns -%}
        {% if key_col != 'age' -%}
            {{ key_col }},
        {% endif -%}
    {% endfor -%}
    {% for signal_col in params.columns_to_check -%}
        {% set outer_loop = loop %}
        {% for age_group in params.age_groups -%}
            {% if loop.last and outer_loop.last -%}
                -- MAX function used here arbitrarily, since age groups are mutually exclusive.
                MAX(CASE WHEN age = '{{ age_group }}' THEN {{ signal_col }} END) AS {{ signal_col }}_{{ age_group }}
            {% else -%}
                MAX(CASE WHEN age = '{{ age_group }}' THEN {{ signal_col }} END) AS {{ signal_col }}_{{ age_group }},
            {% endif -%}
        {% endfor -%}
    {% endfor -%}
FROM {{ params.source }}.{{ params.to_table_name }}
GROUP BY
    {% for key_col in params.key_columns -%}
        {% if key_col != 'age' -%}
            {% if not loop.last -%}
                {{ key_col }},
            {% else -%}
                {{ key_col }}
            {% endif -%}
        {% endif -%}
    {% endfor -%};

DROP TABLE {{ params.source }}.{{ params.to_table_name }};
ALTER TABLE {{ params.source }}.{{ params.to_table_name }}_pivoted RENAME TO {{ params.to_table_name }};
-- 7. Convert pivoted signal columns to double precision type.
{% for col, sql_type in params.signal_schema.items() -%}
    {% for age_group in params.age_groups -%}
        ALTER TABLE {{ params.source }}.{{ params.to_table_name }}
        ALTER COLUMN {{ col }}_{{ age_group }} TYPE {{sql_type}} USING {{ col }}_{{ age_group }}::{{sql_type}};
    {% endfor -%}
{% endfor -%}

ALTER TABLE {{ params.source }}.{{ params.to_table_name }}
ALTER COLUMN {{ params.date_column }} TYPE DATE USING {{ params.date_column }}::DATE;

-- Rename the columns to the names in the signals_map (names we're already
-- committed to using downstream).
{% for old_name, new_name in params.rename_column_mapping -%}
ALTER TABLE {{ params.source }}.{{ params.to_table_name }} RENAME COLUMN {{ old_name }} TO {{ new_name }};
{% endfor -%}
