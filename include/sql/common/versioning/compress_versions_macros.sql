-- Shared by compress_versions.sql and compress_versions_estimate.sql.

-- same_values: TRUE when every value column of two rows is equal. Each column is
-- read as <left><column> and <right><column>. Float columns count NULL and NaN as
-- equal; other columns use IS NOT DISTINCT FROM.

-- in_scope: the signal filter, or TRUE when signal is None.

{% macro same_values(value_columns, left, right) -%}
    {% for column, is_float in value_columns.items() -%}
    {% if is_float -%}
    ((({{ left }}{{ column }} IS NULL OR {{ left }}{{ column }} = 'NaN') AND ({{ right }}{{ column }} IS NULL OR {{ right }}{{ column }} = 'NaN'))
     OR {{ left }}{{ column }} = {{ right }}{{ column }})
    {%- else -%}
    {{ left }}{{ column }} IS NOT DISTINCT FROM {{ right }}{{ column }}
    {%- endif %} AND
    {% endfor -%}
    TRUE
{%- endmacro %}

{% macro in_scope(signal, alias='') -%}
    {% if signal is not none %}{{ alias }}signal = '{{ signal | replace("'", "''") }}'{% else %}TRUE{% endif %}
{%- endmacro %}
