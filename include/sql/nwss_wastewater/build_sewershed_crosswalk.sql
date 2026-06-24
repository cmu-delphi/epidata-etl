-- Materializes a sewershed -> {county, state} crosswalk so the API doesn't
-- have to scan nwss_versioned.aux_data on every geomapping request.

-- NWSS sewersheds aren't yet part of the static geomap crosswalk tables, so there's
-- no `_pairs` table to query. This collects every distinct sewershed/{county,
-- state} pair ever reported, since a sewershed's coverage can change over time
-- and a "latest only" mapping would silently drop valid historical pairs. A
-- sewershed can also serve multiple counties at once (county_fips is a
-- comma-separated list there), so unlike the static crosswalk pairs this
-- mapping is not 1:1.

-- population_served is deliberately omitted -- it disagrees across
-- nwss_source (and occasionally across pcr_target within the same source),
-- so there's no single correct figure per sewershed to attach here.

DROP TABLE IF EXISTS geomap.nwss_sewershed_crosswalk;

CREATE TABLE geomap.nwss_sewershed_crosswalk AS
WITH
-- get the sewershed id's associated with a given state
state_pairs AS (
    SELECT DISTINCT
        geo_value,
        'state' AS other_geo_type,
        state_territory AS other_val,
        NULL::text AS other_name
    FROM nwss_versioned.aux_data
    WHERE NOT is_deleted AND state_territory IS NOT NULL
),
-- county_fips is a comma-separated list when a sewershed serves multiple
-- counties; '00000' is a placeholder FIPS the source uses for some entries
-- and is dropped. counties_served is NOT used for naming -- it's a
-- comma-separated list too, but not reliably in the same order as
-- county_fips (e.g. one DC-area sewershed lists "Fairfax, Prince Georges,
-- District Of Columbia, ..." against fips "24031, 11001, 51013, ..." --
-- 24031 is Montgomery County MD, not Fairfax). The crosswalk's own
-- county_name is used later instead.
county_base AS (
    SELECT DISTINCT geo_value, TRIM(fips) AS county_fips
    FROM nwss_versioned.aux_data, UNNEST(STRING_TO_ARRAY(county_fips, ',')) AS fips
    WHERE NOT is_deleted AND county_fips IS NOT NULL AND TRIM(fips) != '00000'
),
county_pairs AS (
    SELECT
        cb.geo_value,
        'county' AS other_geo_type,
        cb.county_fips AS other_val,
        cn.to_val AS other_name
    FROM county_base cb
    -- get the names from the pairs table
    LEFT JOIN {{ params.crosswalk_table_name }}_pairs cn
        ON cn.from_type = 'county' AND cn.to_type = 'county_name' AND cn.from_val = cb.county_fips
),
pairs AS (
    SELECT * FROM state_pairs
    UNION ALL
    SELECT * FROM county_pairs
)
SELECT geo_value, other_geo_type, other_val, other_name
FROM pairs;

CREATE INDEX nwss_sewershed_crosswalk_geo_value_idx
    ON geomap.nwss_sewershed_crosswalk (geo_value, other_geo_type);
