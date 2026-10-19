INSERT INTO {{ params.pipeline_id }}.{{ params.to_table_name }}
    (signal, geo_type, geo_value, fill_method, time_value, value, wval_category)
(
    SELECT CASE pathogen_target
                {% for raw, renamed in params.pathogen_signal_map.items() -%}
                WHEN '{{ raw }}' THEN '{{ renamed }}_wval'
                {% endfor -%}
            END AS signal
          , '{{ params.geo_type }}' AS geo_type
          , REGEXP_REPLACE(site, '^{{ params.site_id_prefix }}', '') AS geo_value
          , 'source' AS fill_method
          , CAST(week_end AS DATE) AS time_value
          , CAST(site_wval AS DOUBLE PRECISION) AS value
          , LOWER(site_wval_category) AS wval_category
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
    WHERE pathogen_target IN (
        {%- for raw in params.pathogen_signal_map -%}
        '{{ raw }}'{{ ", " if not loop.last }}
        {%- endfor -%}
    )
);
