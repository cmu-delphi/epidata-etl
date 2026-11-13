-- Sibling group of each geo: the parent geo that holds most of its population.
-- A geo that spans parents (an MSA in two states) gets exactly one group.
SELECT DISTINCT ON (from_type, from_val)
    from_type AS geo_type,
    from_val AS geo_value,
    to_type || ':' || to_val AS sibling_group
FROM {{ params.crosswalk_table_name }}_pairs
WHERE (from_type, to_type) IN (
    {% for geo_type, parent_geo_type in params.sibling_parents -%}
    ('{{ geo_type }}', '{{ parent_geo_type }}'){{ ", " if not loop.last }}
    {% endfor -%}
)
ORDER BY from_type, from_val, pop DESC, to_val;
