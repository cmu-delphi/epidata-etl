-- State: median of the site values of every site whose home state it is. A site
-- that crosses a state line counts only in its home state, as in the CDC state WVAL.
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, time_value, delphi_derived, value)
SELECT
    long_table.signal || '{{ params.signal_suffix }}',
    'state',
    site_state.to_val,
    '{{ params.fill_method }}',
    long_table.time_value,
    ('{{ params.fill_method }}' <> 'source'),
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY long_table.value)
FROM {{ params.pipeline_id }}.{{ params.long_table_name }} long_table
JOIN {{ params.pipeline_id }}.{{ params.pairs_table_name }} site_state
    ON site_state.from_type = 'sewershed' AND site_state.to_type = 'state'
    AND site_state.from_val = long_table.geo_value
WHERE long_table.geo_type = '{{ params.geo_type }}' AND long_table.value IS NOT NULL
GROUP BY long_table.signal, site_state.to_val, long_table.time_value;

-- Nation: median of the state medians, territories included.
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }} (signal, geo_type, geo_value, fill_method, time_value, delphi_derived, value)
SELECT signal, 'nation', 'us', fill_method, time_value, (fill_method <> 'source'), PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY value)
FROM {{ params.pipeline_id }}.{{ params.long_table_name }}
WHERE geo_type = 'state' AND signal LIKE '%{{ params.signal_suffix }}'
GROUP BY signal, fill_method, time_value;
