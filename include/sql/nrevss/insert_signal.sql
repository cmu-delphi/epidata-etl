INSERT INTO {{ params.pipeline_id }}.{{ params.to_table_name }}
({% for col in params.columns %}
    {{ col }}{% if not loop.last %}, {% endif %}
{% endfor %})
SELECT  CASE {% for pathogen in params.pathogen_aliases -%}
             WHEN Pathogen = '{{ pathogen }}' THEN '{{ params.pathogen_aliases[pathogen] }}'
             {% endfor -%}
             END || '_' ||
        CASE {% for signal in params.signal_aliases -%}
             WHEN '{{ params.signal }}' = '{{ signal }}'
             THEN '{{ params.signal_aliases[signal] }}'
             {% endfor -%}
        END AS signal
      , geo_type AS geo_type
      , geo_value AS geo_value
      , fill_method AS fill_method
      , time_value AS time_value
      , CAST({{ params.signal }} AS DOUBLE PRECISION) AS value
FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
WHERE {{ params.signal }} IS NOT NULL
      AND (Subtype IS NULL OR Subtype = 'Combined Type') -- Ignoring subtypes
ON CONFLICT ({% for unq in params.unique_cols %}{% if not loop.first %}, {% endif %}{{ unq }}{% endfor %}) DO NOTHING;
