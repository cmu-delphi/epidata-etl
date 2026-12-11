INSERT INTO {{ params.pipeline_id }}.{{ params.to_table_name }}
({% for col in params.columns %}
    {{ col }}{% if not loop.last %}, {% endif %}
{% endfor %})
SELECT '{{ params.signal }}' AS signal
     , geo_type AS geo_type
     , geo_value AS geo_value
     , 'source' AS fill_method
     , time_value AS time_value
     , ('source' <> 'source') AS delphi_derived
     , CAST({{ params.signal }} AS DOUBLE PRECISION) AS value
FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
WHERE {{ params.signal }} IS NOT NULL
ON CONFLICT ({% for unq in params.unique_cols %}{% if not loop.first %}, {% endif %}{{ unq }}{% endfor %}) DO NOTHING;
