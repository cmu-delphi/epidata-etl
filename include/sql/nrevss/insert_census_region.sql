 WITH A AS (
     SELECT signal
          , time_value
          , 'Census_region' AS geo_type
          , '{{ params.region }}' geo_value
          , {{ params.aggregations[params.signal] }}(value) AS value
     FROM {{ params.pipeline_id }}.{{ params.table_name }}
     WHERE geo_type = 'State'
           AND geo_value IN ({% for state in params.census_regions[params.region] %}'{{ state }}'{% if not loop.last %},{% endif %}{% endfor %})
           AND signal LIKE '%{{ params.signal }}'
     GROUP BY signal, time_value, geo_type, geo_value
 )

 INSERT INTO {{ params.pipeline_id }}.{{ params.table_name }}
 SELECT * FROM A