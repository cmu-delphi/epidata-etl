SELECT DISTINCT long_table.geo_value
FROM {{ params.pipeline_id }}.{{ params.long_table_name }} long_table
WHERE long_table.geo_type = 'sewershed'
    AND NOT EXISTS (
        SELECT 1 FROM {{ params.pipeline_id }}.{{ params.pairs_table_name }} pairs
        WHERE pairs.from_type = 'sewershed' AND pairs.to_type = '{{ params.msa_state_geo }}'
            AND pairs.from_val = long_table.geo_value
    )
ORDER BY long_table.geo_value;
