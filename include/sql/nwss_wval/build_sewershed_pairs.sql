-- Builds a crosswalk `_pairs` table for this run, in the shape that the common
-- geomap SQL reads, with two more columns (time_value, signal):
--   sewershed -> msa, hsa_nci, msa_state   pop = WVAL population_served of the
--                                          row (site, week, signal) x the share
--                                          of the site in that target
--   sewershed -> state                     pop NULL; the states of a site, for
--                                          the median (not a geomap weight)
--   msa_state -> state                     pop = census population of the piece
--                                          (the static msa -> state pair), or
--                                          for a state-only piece the summed
--                                          population_served of its sites;
--                                          time_value and signal are NULL
--
-- The static half (county -> msa, hsa_nci, state, and msa -> state) comes from
-- the geomap crosswalk.
--
-- Counties of a site: the delphi_nwss sewershed crosswalk has the county FIPS,
-- but it collects every county ever reported and some of those are wrong. A
-- site keeps a FIPS only if WVAL counties_served lists its name. The names
-- match in any state, because counties_served lists out-of-state counties
-- without their state. The share of a site in a county is the county census
-- population over the census population of all kept counties of the site.
--
-- A site with no kept county (counties_served is NULL, none of its names
-- matches, or the jurisdiction has no counties in the crosswalk, for example
-- GU and VI) goes to one state-only piece in its home state. That piece has
-- no msa or hsa_nci, so the site counts in state and above only. Its weight
-- is static, like the other piece weights: the largest population_served of
-- each of its sites over all rows, summed.

{#- County names in the two sources differ in form: "St. Bernard Parish LA" in
    the crosswalk, "Saint Bernard" in WVAL. Both sides go through this key. -#}
{% macro name_key(expr) -%}
REGEXP_REPLACE(
    REGEXP_REPLACE(
        REGEXP_REPLACE(LOWER({{ expr }}), '[''.]|\([a-z]\)', '', 'g'),
        '\mst\M', 'saint', 'g'
    ),
    '\m(city and borough|census area|municipality|borough|county|parish|city)\M|[^a-z]', '', 'g'
)
{%- endmacro %}

DROP TABLE IF EXISTS {{ params.pipeline_id }}.{{ params.pairs_table_name }};

CREATE TABLE {{ params.pipeline_id }}.{{ params.pairs_table_name }} AS
WITH
wval_site AS (
    SELECT DISTINCT geo_value AS site_id, counties_served
    FROM {{ params.pipeline_id }}.{{ params.aux_table_name }}
),
wval_county_key AS (
    SELECT DISTINCT wval_site.site_id, {{ name_key("TRIM(county_name)") }} AS name_key
    FROM wval_site, UNNEST(STRING_TO_ARRAY(wval_site.counties_served, ',')) AS county_name
),
county_geo AS (
    SELECT
        county_msa.from_val AS county,
        county_msa.to_val AS msa,
        county_state.to_val AS state,
        county_hsa.to_val AS hsa_nci,
        county_msa.pop,
        -- Crosswalk names end in the state code, sometimes with a flag: "Bedford VA (R)".
        {{ name_key("REGEXP_REPLACE(county_name.to_val, ' [A-Z]{2}( [(][A-Z][)])?$', '')") }} AS name_key
    FROM {{ params.crosswalk_table_name }}_pairs county_msa
    JOIN {{ params.crosswalk_table_name }}_pairs county_state
        ON county_state.from_type = 'county' AND county_state.to_type = 'state'
        AND county_state.from_val = county_msa.from_val
    JOIN {{ params.crosswalk_table_name }}_pairs county_name
        ON county_name.from_type = 'county' AND county_name.to_type = 'county_name'
        AND county_name.from_val = county_msa.from_val
    LEFT JOIN {{ params.crosswalk_table_name }}_pairs county_hsa
        ON county_hsa.from_type = 'county' AND county_hsa.to_type = 'hsa_nci'
        AND county_hsa.from_val = county_msa.from_val
    WHERE county_msa.from_type = 'county' AND county_msa.to_type = 'msa'
),
site_county AS (
    SELECT DISTINCT wval_county_key.site_id, county_geo.county, county_geo.msa, county_geo.state, county_geo.hsa_nci, county_geo.pop
    FROM wval_county_key
    JOIN {{ params.sewershed_crosswalk_table }} sewershed_county
        ON sewershed_county.geo_value = wval_county_key.site_id AND sewershed_county.other_geo_type = 'county'
    JOIN county_geo
        ON county_geo.county = sewershed_county.other_val AND county_geo.name_key = wval_county_key.name_key
),
site_share AS (
    SELECT site_id, msa, state, hsa_nci, pop / SUM(pop) OVER (PARTITION BY site_id) AS share
    FROM site_county
),
state_only_site AS (
    SELECT DISTINCT wval_site.site_id, sewershed_state.other_val AS state
    FROM wval_site
    JOIN {{ params.sewershed_crosswalk_table }} sewershed_state
        ON sewershed_state.geo_value = wval_site.site_id AND sewershed_state.other_geo_type = 'state'
    WHERE wval_site.site_id NOT IN (SELECT site_id FROM site_share)
),
state_only_piece AS (
    SELECT state, SUM(site_pop) AS pop
    FROM (
        SELECT state_only_site.state, MAX(aux.population_served) AS site_pop
        FROM state_only_site
        JOIN {{ params.pipeline_id }}.{{ params.aux_table_name }} aux ON aux.geo_value = state_only_site.site_id
        WHERE aux.population_served > 0
        GROUP BY state_only_site.site_id, state_only_site.state
    ) site_max
    GROUP BY state
),
site_target AS (
    SELECT site_id, 'msa' AS to_type, msa AS to_val, SUM(share) AS share
    FROM site_share
    GROUP BY site_id, msa
    UNION ALL
    SELECT site_id, 'hsa_nci', hsa_nci, SUM(share)
    FROM site_share
    WHERE hsa_nci IS NOT NULL
    GROUP BY site_id, hsa_nci
    UNION ALL
    SELECT site_id, '{{ params.msa_state_geo }}', msa || '_' || state, SUM(share)
    FROM site_share
    GROUP BY site_id, msa, state
    UNION ALL
    SELECT site_id, '{{ params.msa_state_geo }}', '{{ params.state_only_piece_prefix }}' || state, 1.0
    FROM state_only_site
),
-- The home state of the site (from the delphi_nwss crosswalk) and every state of its kept counties.
site_state AS (
    SELECT site_id, state FROM site_share
    UNION
    SELECT sewershed_state.geo_value, sewershed_state.other_val
    FROM {{ params.sewershed_crosswalk_table }} sewershed_state
    WHERE sewershed_state.other_geo_type = 'state'
        AND sewershed_state.geo_value IN (SELECT site_id FROM wval_site)
)
SELECT
    'sewershed' AS from_type,
    site_target.site_id AS from_val,
    site_target.to_type,
    site_target.to_val,
    aux.time_value,
    aux.signal,
    aux.population_served * site_target.share AS pop
FROM site_target
JOIN {{ params.pipeline_id }}.{{ params.aux_table_name }} aux ON aux.geo_value = site_target.site_id
WHERE aux.population_served > 0
UNION ALL
SELECT 'sewershed', site_id, 'state', state, NULL::DATE, NULL::TEXT, NULL::DOUBLE PRECISION
FROM site_state
UNION ALL
SELECT '{{ params.msa_state_geo }}', from_val || '_' || to_val, 'state', to_val, NULL, NULL, pop
FROM {{ params.crosswalk_table_name }}_pairs
WHERE from_type = 'msa' AND to_type = 'state'
UNION ALL
SELECT '{{ params.msa_state_geo }}', '{{ params.state_only_piece_prefix }}' || state, 'state', state, NULL::DATE, NULL::TEXT, pop
FROM state_only_piece;
