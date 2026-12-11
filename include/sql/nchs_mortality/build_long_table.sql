-- Melts the normalized wide table into the long signal table. Each count
-- metric expands to {base}_num (raw count) and {base}_prop (per
-- incidence_base capita, population from the pinned crosswalk's _geo_pop);
-- ratio metrics pass through under their base name. NULL metric values are
-- kept (missing weeks stay visible to versioning); a missing population makes
-- only the _prop row NULL.
--
-- Params:
--   source, from_table_name, to_table_name -- normalized input, long output.
--   count_signals (non-empty), ratio_signals -- signal base column names.
--   incidence_base -- prop scale (100000).
--   crosswalk_table_name -- resolved geomap crosswalk (for _geo_pop).

INSERT INTO {{ params.source }}.{{ params.to_table_name }}
    (signal, geo_type, geo_value, fill_method, delphi_derived, time_value, value)
SELECT
    m.signal,
    n.geo_type,
    n.geo_value,
    'source' AS fill_method,
    ('source' <> 'source') AS delphi_derived,
    n.time_value,
    m.value
FROM {{ params.source }}.{{ params.from_table_name }} n
LEFT JOIN {{ params.crosswalk_table_name }}_geo_pop pop
ON pop.geo_type = n.geo_type AND pop.geo_val = n.geo_value
CROSS JOIN LATERAL (
    VALUES
        {% for base in params.ratio_signals -%}
        ('{{ base }}', n.{{ base }}),
        {% endfor -%}
        {% for base in params.count_signals -%}
        ('{{ base }}_num', n.{{ base }}),
        ('{{ base }}_prop', n.{{ base }} / CAST(pop.pop AS float8) * {{ params.incidence_base }}){{ "," if not loop.last }}
        {% endfor -%}
) AS m(signal, value);
