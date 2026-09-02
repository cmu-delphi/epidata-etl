-- Normalize one raw FluView sheet into typed value columns + cast-api geo/time.
--
-- Params:
--   source          schema (== pipeline id, "fluview")
--   from_table_name raw all-TEXT staging table
--   to_table_name   normalized output table
--   value_columns   list of raw columns to cast to DOUBLE PRECISION ('X'/'' -> NULL)
--
-- Output also carries a constant fill_method = 'source'; reconstruct_ny.sql later
-- inserts New York rows into this same table with a different fill_method.
-- Geo mapping (RESEARCH §4): CDC REGION TYPE / REGION -> geo_type / geo_value.
--   National        -> nation / us
--   HHS Regions     -> hhs    / <region number>
--   Census Divisions-> census_division / <division number 1-9>
--                     CDC sends division *names* ("New England"), not numbers, so
--                     they are mapped explicitly below. geo_type/geo_value match
--                     the repo-wide convention (geomap crosswalk, nssp, sleepcycle):
--                     census_division holds the number, never the name.
--   States          -> state  / <2-letter abbrev>, with New York split into
--                       nyc (New York City) and ny_minus_nyc (rest-of-NY) per the spec.
--
-- time_value: the epiweek's week-ending Saturday. MMWR week 1 always contains
-- Jan 4, so the Saturday of MMWR week `w` of year `y` is the Saturday of the
-- week containing Jan 4, plus (w-1) weeks. Seasonal rows (season non-empty)
-- use week 40 of the season's starting year ("Season 2024-25" -> 202440),
-- matching the old pipeline; weekly rows use year + week instead.

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    {% for c in params.value_columns -%}
    CAST(NULLIF(NULLIF({{ c }}, 'X'), '') AS DOUBLE PRECISION) AS {{ c }},
    {% endfor -%}
    'source' AS fill_method,
    CASE
        WHEN region_type ILIKE 'National%' THEN 'nation'
        WHEN region_type ILIKE 'HHS%'      THEN 'hhs'
        WHEN region_type ILIKE 'Census%'   THEN 'census_division'
        WHEN region_type ILIKE 'State%'    THEN 'state'
    END AS geo_type,
    CASE
        WHEN region_type ILIKE 'National%' THEN 'us'
        WHEN region_type ILIKE 'HHS%'      THEN substring(region FROM '[0-9]+')
        -- CDC delivers census divisions as names with no digits, so the numeric
        -- substring never matches; map the nine names explicitly (numbers per
        -- CDC metadata `censusregions[].regionnumber`). An unrecognized name
        -- yields NULL rather than a silently-different geo_value.
        WHEN region_type ILIKE 'Census%'   THEN CASE region
            WHEN 'New England'        THEN '1'
            WHEN 'Mid-Atlantic'       THEN '2'
            WHEN 'East North Central' THEN '3'
            WHEN 'West North Central' THEN '4'
            WHEN 'South Atlantic'     THEN '5'
            WHEN 'East South Central' THEN '6'
            WHEN 'West South Central' THEN '7'
            WHEN 'Mountain'           THEN '8'
            WHEN 'Pacific'            THEN '9'
            ELSE substring(region FROM '[0-9]+')
        END
        WHEN region_type ILIKE 'State%'    THEN CASE region
            WHEN 'Alabama' THEN 'al' WHEN 'Alaska' THEN 'ak' WHEN 'Arizona' THEN 'az'
            WHEN 'Arkansas' THEN 'ar' WHEN 'California' THEN 'ca' WHEN 'Colorado' THEN 'co'
            WHEN 'Connecticut' THEN 'ct' WHEN 'Delaware' THEN 'de' WHEN 'Florida' THEN 'fl'
            WHEN 'Georgia' THEN 'ga' WHEN 'Hawaii' THEN 'hi' WHEN 'Idaho' THEN 'id'
            WHEN 'Illinois' THEN 'il' WHEN 'Indiana' THEN 'in' WHEN 'Iowa' THEN 'ia'
            WHEN 'Kansas' THEN 'ks' WHEN 'Kentucky' THEN 'ky' WHEN 'Louisiana' THEN 'la'
            WHEN 'Maine' THEN 'me' WHEN 'Maryland' THEN 'md' WHEN 'Massachusetts' THEN 'ma'
            WHEN 'Michigan' THEN 'mi' WHEN 'Minnesota' THEN 'mn' WHEN 'Mississippi' THEN 'ms'
            WHEN 'Missouri' THEN 'mo' WHEN 'Montana' THEN 'mt' WHEN 'Nebraska' THEN 'ne'
            WHEN 'Nevada' THEN 'nv' WHEN 'New Hampshire' THEN 'nh' WHEN 'New Jersey' THEN 'nj'
            WHEN 'New Mexico' THEN 'nm' WHEN 'North Carolina' THEN 'nc' WHEN 'North Dakota' THEN 'nd'
            WHEN 'Ohio' THEN 'oh' WHEN 'Oklahoma' THEN 'ok' WHEN 'Oregon' THEN 'or'
            WHEN 'Pennsylvania' THEN 'pa' WHEN 'Rhode Island' THEN 'ri' WHEN 'South Carolina' THEN 'sc'
            WHEN 'South Dakota' THEN 'sd' WHEN 'Tennessee' THEN 'tn' WHEN 'Texas' THEN 'tx'
            WHEN 'Utah' THEN 'ut' WHEN 'Vermont' THEN 'vt' WHEN 'Virginia' THEN 'va'
            WHEN 'Washington' THEN 'wa' WHEN 'West Virginia' THEN 'wv' WHEN 'Wisconsin' THEN 'wi'
            WHEN 'Wyoming' THEN 'wy'
            WHEN 'District of Columbia' THEN 'dc'
            WHEN 'Puerto Rico' THEN 'pr'
            WHEN 'Virgin Islands' THEN 'vi'
            WHEN 'Commonwealth of the Northern Mariana Islands' THEN 'mp'
            WHEN 'Guam' THEN 'gu'
            WHEN 'American Samoa' THEN 'as'
            -- New York is delivered split: NYC and rest-of-NY. Publish both as
            -- 'nyc' / 'ny_minus_nyc'; combined 'ny' is reconstructed from the two
            -- downstream (see reconstruct_ny.sql).
            WHEN 'New York City' THEN 'nyc'
            WHEN 'New York' THEN 'ny_minus_nyc'
        END
    END AS geo_value,
    CASE
        WHEN NULLIF(season, '') IS NOT NULL THEN (
            make_date(CAST(substring(season FROM '[0-9]{4}') AS INT), 1, 4)
            + (6 - EXTRACT(DOW FROM make_date(CAST(substring(season FROM '[0-9]{4}') AS INT), 1, 4)))::int
            + (40 - 1) * 7
        )::date
        ELSE (
            make_date(CAST(year AS INT), 1, 4)
            + (6 - EXTRACT(DOW FROM make_date(CAST(year AS INT), 1, 4)))::int
            + (CAST(week AS INT) - 1) * 7
        )::date
    END AS time_value
FROM {{ params.source }}.{{ params.from_table_name }};
