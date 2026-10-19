-- Builds a crosswalk `_pairs` table for this run, in the shape that the common
-- geomap SQL reads (from_type, from_val, to_type, to_val, pop). It has these
-- mappings:
--   sewershed -> msa        weight: population_served
--   sewershed -> hsa_nci    weight: population_served
--   sewershed -> msa_state  weight: population_served
--   msa_state -> state      weight: census population of the piece, which is
--                           the msa -> state pair in the static crosswalk
--
-- The static half (county -> msa, hsa_nci, state, and msa -> state) comes from
-- the geomap crosswalk. This file only adds what changes with the sewershed
-- data: the sewershed -> county map, the shared population_served weights,
-- and the territory pieces.
--
-- A sewershed that serves more than one county splits its population_served
-- across those counties, in proportion to the county census population. County
-- FIPS that the crosswalk does not have (the source has junk values such as
-- 11000) drop out, and the remaining counties share the full weight. Some
-- counties have no hsa_nci (all of PR, and a few renamed or merged counties);
-- their share of the weight goes to no hsa_nci.
--
-- Jurisdictions that the crosswalk does not have (for example GU and VI) have
-- no counties. Their sewersheds go to one piece per jurisdiction, which maps
-- only to that jurisdiction's state.

DROP TABLE IF EXISTS {{ params.pipeline_id }}.{{ params.pairs_table_name }};

CREATE TABLE {{ params.pipeline_id }}.{{ params.pairs_table_name }} AS
WITH
-- delphi_nwss and delphi_nwss_wval both keep this table up to date (see
-- common/sewershed/upsert_sewershed_population.sql).
site_population AS (
    SELECT geo_value AS site_id, population_served
    FROM {{ params.sewershed_population_table }}
),
county_geo AS (
    SELECT
        county_msa.from_val AS county,
        county_msa.to_val AS msa,
        county_state.to_val AS state,
        county_hsa.to_val AS hsa_nci,
        county_msa.pop
    FROM {{ params.crosswalk_table_name }}_pairs county_msa
    JOIN {{ params.crosswalk_table_name }}_pairs county_state
        ON county_state.from_type = 'county' AND county_state.to_type = 'state'
        AND county_state.from_val = county_msa.from_val
    LEFT JOIN {{ params.crosswalk_table_name }}_pairs county_hsa
        ON county_hsa.from_type = 'county' AND county_hsa.to_type = 'hsa_nci'
        AND county_hsa.from_val = county_msa.from_val
    WHERE county_msa.from_type = 'county' AND county_msa.to_type = 'msa'
),
site_county AS (
    SELECT
        site_population.site_id,
        county_geo.msa,
        county_geo.state,
        county_geo.hsa_nci,
        site_population.population_served * county_geo.pop
            / SUM(county_geo.pop) OVER (PARTITION BY site_population.site_id) AS pop
    FROM site_population
    JOIN {{ params.sewershed_crosswalk_table }} sewershed_county
        ON sewershed_county.geo_value = site_population.site_id AND sewershed_county.other_geo_type = 'county'
    JOIN county_geo ON county_geo.county = sewershed_county.other_val
),
territory_site AS (
    SELECT site_population.site_id, sewershed_state.other_val AS state, site_population.population_served AS pop
    FROM site_population
    JOIN {{ params.sewershed_crosswalk_table }} sewershed_state
        ON sewershed_state.geo_value = site_population.site_id AND sewershed_state.other_geo_type = 'state'
    WHERE sewershed_state.other_val NOT IN (
            SELECT geo_val FROM {{ params.crosswalk_table_name }}_geo_pop WHERE geo_type = 'state'
        )
        AND site_population.site_id NOT IN (SELECT site_id FROM site_county)
)
SELECT 'sewershed' AS from_type, site_id AS from_val, 'msa' AS to_type, msa AS to_val, SUM(pop) AS pop
FROM site_county
GROUP BY site_id, msa
UNION ALL
SELECT 'sewershed', site_id, 'hsa_nci', hsa_nci, SUM(pop)
FROM site_county
WHERE hsa_nci IS NOT NULL
GROUP BY site_id, hsa_nci
UNION ALL
SELECT 'sewershed', site_id, '{{ params.msa_state_geo }}', msa || '_' || state, SUM(pop)
FROM site_county
GROUP BY site_id, msa, state
UNION ALL
SELECT 'sewershed', site_id, '{{ params.msa_state_geo }}', '{{ params.territory_piece_prefix }}' || state, pop
FROM territory_site
UNION ALL
SELECT '{{ params.msa_state_geo }}', from_val || '_' || to_val, 'state', to_val, pop
FROM {{ params.crosswalk_table_name }}_pairs
WHERE from_type = 'msa' AND to_type = 'state'
UNION ALL
SELECT '{{ params.msa_state_geo }}', '{{ params.territory_piece_prefix }}' || state, 'state', state, SUM(pop)
FROM territory_site
GROUP BY state;
