-- This is a generic command to fix all the issues with the NSSP table.
-- 1. Make sure to zero-pad the FIPs codes.
UPDATE {{ params.table_name }} SET fips = LPAD(fips, 5, '0');
-- 2. Filter out rows where all the values are null.
DELETE FROM {{ params.table_name }} WHERE
    {% for key in params.columns_to_check -%}
        {% if not loop.last -%}
            {{ key }} IS NULL AND
        {% else -%}
            {{ key }} IS NULL
        {% endif -%}
    {% endfor -%};
-- 3. Wyoming 0s are actually NULLs.
{% for key in params.columns_to_check -%}
    UPDATE {{ params.table_name }}
    SET {{ key }} = double precision 'NaN'
    WHERE {{ key }} = 0 and geography = 'Wyoming';
{% endfor -%}
-- 4. TODO: More?