SELECT geo_type, geo_val AS geo_value, pop AS population
FROM {{ params.crosswalk_table_name }}_geo_pop
WHERE geo_type IN ({% for geo_type in params.geo_types %}'{{ geo_type }}'{{ ", " if not loop.last }}{% endfor %});
