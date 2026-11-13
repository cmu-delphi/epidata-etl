-- Normalize one raw sheet: typed value columns, geo_type/geo_value, time_value,
-- fill_method = 'source'. See dags/delphi_fluview/README.md ("normalize",
-- "Geo mapping").
--
-- Params:
--   source          schema (== pipeline id, "fluview")
--   from_table_name raw all-TEXT table
--   to_table_name   normalized table
--   value_columns   raw columns cast to DOUBLE PRECISION ('X' and '' -> NULL)
--
-- Geo: National -> nation/us; HHS Regions -> hhs/<number>; Census Regions ->
-- census_division/<1-9> (CDC sends names, mapped below; a bare number also
-- works); States -> state/<abbrev>, with New York City -> nyc and New York ->
-- ny_minus_nyc. reconstruct_ny.sql adds ny rows to this table afterwards.
--
-- time_value is the epiweek's week-ending Saturday. MMWR week 1 contains Jan 4,
-- so week w is the Saturday of the week containing Jan 4 plus (w-1) weeks.
-- Rows with a season use week 40 of the season's starting year; other rows use
-- year and week.

DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    {% for c in params.value_columns -%}
    CAST(NULLIF(NULLIF({{ c }}, 'X'), '') AS DOUBLE PRECISION) AS {{ c }},
    {% endfor -%}
    'source' AS fill_method,
    FALSE AS delphi_derived,  -- 'source' <> 'source'
    CASE
        WHEN region_type ILIKE 'National%' THEN 'nation'
        WHEN region_type ILIKE 'HHS%'      THEN 'hhs'
        WHEN region_type ILIKE 'Census%'   THEN 'census_division'
        WHEN region_type ILIKE 'State%'    THEN 'state'
    END AS geo_type,
    CASE
        WHEN region_type ILIKE 'National%' THEN 'us'
        WHEN region_type ILIKE 'HHS%'      THEN substring(region FROM '[0-9]+')
        -- Division numbers follow CDC metadata censusregions[].regionnumber.
        -- An unrecognized name yields NULL.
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
            -- CDC's "New York" excludes NYC; reconstruct_ny.sql builds full 'ny'.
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
