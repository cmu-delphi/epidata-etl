INSERT INTO {{ params.pipeline_id }}.{{ params.to_table_name }}
    (pcr_target, signal, nwss_source, geo_type, geo_value, fill_method, delphi_derived, time_value, value, sample_index)
(
    SELECT pcr_target AS pcr_target
          , CASE pcr_target
                -- normalize the names if necessary
                {% for raw, renamed in params.pcr_target_map.items() -%}
                WHEN '{{ raw }}' THEN '{{ renamed }}'
                {% endfor -%}
                ELSE pcr_target
            END || '_{{ params.signal | replace("pcr_target_", "") }}' AS signal
          , source AS nwss_source
          , '{{ params.geo_type }}' AS geo_type
          , {{ params.geo_col }} AS geo_value
          , 'source' AS fill_method
          , ('source' <> 'source') AS delphi_derived
          , CAST({{ params.time_col }} AS DATE) AS time_value
          , CAST({{ params.signal }} AS DOUBLE PRECISION) AS value
          , sample_index
    FROM {{ params.pipeline_id }}.{{ params.from_table_name }}
    WHERE {{ params.signal }} IS NOT NULL AND
    (
      {% for raw, renamed in params.pcr_target_map.items() -%}
        pcr_target = '{{ raw }}'{{ " OR" if not loop.last }}
      {% endfor -%}
    )
);
