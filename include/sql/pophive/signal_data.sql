{% for key in params.columns_to_check -%}
    INSERT INTO {{ params.source }}.{{ params.long_table_name }}
    SELECT
        '{{ key }}' as signal,
        'state' as geo_type,
        geography as geo_value,
        'TODO' as fill_method,
        time as time_value,
        {{ key }} as val
    FROM {{ params.source }}.{{ params.source_table_name }} WHERE {{ key }} IS NOT NULL;
{% endfor -%}