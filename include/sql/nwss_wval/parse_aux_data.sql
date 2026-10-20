INSERT INTO {{ params.pipeline_id }}.{{ params.to_table_name }}
    (signal, geo_value, time_value, state_territory, counties_served, population_served, source, date_included_in_wval, wval_category)
(
    SELECT CASE pathogen_target
                {% for raw, renamed in params.pathogen_signal_map.items() -%}
                WHEN '{{ raw }}' THEN '{{ renamed }}_wval'
                {% endfor -%}
            END AS signal
          , REGEXP_REPLACE(site, '^{{ params.site_id_prefix }}', '') AS geo_value
          , CAST(week_end AS DATE) AS time_value
          , state_territory
          , counties_served
          , CAST(population_served AS DOUBLE PRECISION) AS population_served
          , source
          , CAST(date_included_in_wval AS DATE) AS date_included_in_wval
          , LOWER(site_wval_category) AS wval_category
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
    WHERE pathogen_target IN (
        {%- for raw in params.pathogen_signal_map -%}
        '{{ raw }}'{{ ", " if not loop.last }}
        {%- endfor -%}
    )
);
