-- We need to pull data from many tables and union them together. Currently,
-- this doesn't take into account the different missing value fill methods.
{% for signal_name, geo_type, fill_method in params.signal_names_and_geo_types %}
SELECT
    'nhsn' as source,
    '{{ signal_name }}' as signal,
    '{{ geo_type }}' as geo_type,
    geo_id as geo_value,
    REPLACE(LEFT(CAST(time_value AS VARCHAR), 10), '-' , '') as time_value,
    val as value,
    NULL as sample_size,
    NULL as se
FROM {{ params.schema_name }}.{{ signal_name }}_{{ geo_type }}{{ fill_method }}_{{ ds_nodash }}
{% if not loop.last %}
UNION
{% endif %}
{% endfor %}
