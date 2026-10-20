-- State: median of the site values of every site in the state. A site is in a
-- state if it is its home state or if one of its counties is in it, so a site
-- that crosses a state line counts in each of its states.
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT
    long_table.signal || '{{ params.signal_suffix }}',
    'state',
    site_state.to_val,
    '{{ params.fill_method }}',
    long_table.time_value,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY long_table.value)
FROM {{ params.pipeline_id }}.{{ params.long_table_name }} long_table
JOIN {{ params.pipeline_id }}.{{ params.pairs_table_name }} site_state
    ON site_state.from_type = 'sewershed' AND site_state.to_type = 'state'
    AND site_state.from_val = long_table.geo_value
WHERE long_table.geo_type = '{{ params.geo_type }}' AND long_table.value IS NOT NULL
GROUP BY long_table.signal, site_state.to_val, long_table.time_value;

-- Nation: median of the state medians, territories included.
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, time_value, value)
SELECT signal, 'nation', 'us', fill_method, time_value, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY value)
FROM {{ params.pipeline_id }}.{{ params.long_table_name }}
WHERE geo_type = 'state' AND signal LIKE '%{{ params.signal_suffix }}'
GROUP BY signal, fill_method, time_value;
