SET search_path TO {{ params.source }};

-- *** BEGIN PIPELINE ***
DELETE FROM nndss_raw;
-- Insert new data into current table
INSERT INTO nndss_raw
(
    reporting_area,
    current_mmwr_year,
    mmwr_week,
    label,
    current_week,
    current_week_flag,
    previous_52_week_max,
    previous_52_week_max_flag,
    cumulative_ytd_current_mmwr_year,
    cumulative_ytd_current_mmwr_year_flag,
    cumulative_ytd_previous_mmwr_year,
    cumulative_ytd_previous_mmwr_year_flag,
    location1,
    location2,
    sort_order,
    geocode
)
SELECT
    reporting_area,
    current_mmwr_year,
    mmwr_week,
    label,
    current_week,
    current_week_flag,
    previous_52_week_max,
    previous_52_week_max_flag,
    cumulative_ytd_current_mmwr_year,
    cumulative_ytd_current_mmwr_year_flag,
    cumulative_ytd_previous_mmwr_year,
    cumulative_ytd_previous_mmwr_year_flag,
    location1,
    location2,
    sort_order,
    geocode
FROM pull_data_{{ ds_nodash }};


-- Insert new data into current table
INSERT INTO nndss_current
(
    reporting_area,
    current_mmwr_year,
    mmwr_week,
    label,
    current_week,
    current_week_flag,
    previous_52_week_max,
    previous_52_week_max_flag,
    cumulative_ytd_current_mmwr_year,
    cumulative_ytd_current_mmwr_year_flag,
    cumulative_ytd_previous_mmwr_year,
    cumulative_ytd_previous_mmwr_year_flag,
    location1,
    location2,
    sort_order,
    geocode
)
SELECT
    nndss_raw.reporting_area,
    nndss_raw.current_mmwr_year,
    nndss_raw.mmwr_week,
    nndss_raw.label,
    nndss_raw.current_week,
    nndss_raw.current_week_flag,
    nndss_raw.previous_52_week_max,
    nndss_raw.previous_52_week_max_flag,
    nndss_raw.cumulative_ytd_current_mmwr_year,
    nndss_raw.cumulative_ytd_current_mmwr_year_flag,
    nndss_raw.cumulative_ytd_previous_mmwr_year,
    nndss_raw.cumulative_ytd_previous_mmwr_year_flag,
    nndss_raw.location1,
    nndss_raw.location2,
    nndss_raw.sort_order,
    nndss_raw.geocode
FROM
    nndss_raw
    LEFT JOIN nndss_current
        ON nndss_current.reporting_area = nndss_raw.reporting_area
        AND nndss_current.current_mmwr_year = nndss_raw.current_mmwr_year
        AND nndss_current.mmwr_week = nndss_raw.mmwr_week
        AND nndss_current.label = nndss_raw.label
WHERE
    nndss_current.label IS NULL
;

-- reporting_area, current_mmwr_year, mmwr_week, label

-- Update data in current table
UPDATE nndss_current
SET
    current_week = nndss_raw.current_week,
    current_week_flag = nndss_raw.current_week_flag,
    previous_52_week_max = nndss_raw.previous_52_week_max,
    previous_52_week_max_flag = nndss_raw.previous_52_week_max_flag,
    cumulative_ytd_current_mmwr_year = nndss_raw.cumulative_ytd_current_mmwr_year,
    cumulative_ytd_current_mmwr_year_flag = nndss_raw.cumulative_ytd_current_mmwr_year_flag,
    cumulative_ytd_previous_mmwr_year = nndss_raw.cumulative_ytd_previous_mmwr_year,
    cumulative_ytd_previous_mmwr_year_flag = nndss_raw.cumulative_ytd_previous_mmwr_year_flag,
    location1 = nndss_raw.location1,
    location2 = nndss_raw.location2,
    sort_order = nndss_raw.sort_order,
    geocode = nndss_raw.geocode
FROM
    nndss_raw
WHERE
    nndss_current.reporting_area = nndss_raw.reporting_area
    AND nndss_current.current_mmwr_year = nndss_raw.current_mmwr_year
    AND nndss_current.mmwr_week = nndss_raw.mmwr_week
    AND nndss_current.label = nndss_raw.label
    AND
    (
        -- does everything need passed through isnull? TBD.
        nndss_current.current_week <> nndss_raw.current_week
        OR nndss_current.current_week_flag <> nndss_raw.current_week_flag
        OR nndss_current.previous_52_week_max <> nndss_raw.previous_52_week_max
        OR nndss_current.previous_52_week_max_flag <> nndss_raw.previous_52_week_max_flag
        OR nndss_current.cumulative_ytd_current_mmwr_year <> nndss_raw.cumulative_ytd_current_mmwr_year
        OR nndss_current.cumulative_ytd_current_mmwr_year_flag <> nndss_raw.cumulative_ytd_current_mmwr_year_flag
        OR nndss_current.cumulative_ytd_previous_mmwr_year <> nndss_raw.cumulative_ytd_previous_mmwr_year
        OR nndss_current.cumulative_ytd_previous_mmwr_year_flag <> nndss_raw.cumulative_ytd_previous_mmwr_year_flag
        OR nndss_current.location1 <> nndss_raw.location1
        OR nndss_current.location2 <> nndss_raw.location2
        OR nndss_current.sort_order <> nndss_raw.sort_order
        OR nndss_current.geocode <> nndss_raw.geocode
    )
;

-- Delete data from current table (is this even a thing?)
WITH delete_me AS
(
    SELECT
        nndss_current.reporting_area,
        nndss_current.current_mmwr_year,
        nndss_current.mmwr_week,
        nndss_current.label
    FROM
        nndss_raw
    LEFT JOIN nndss_current
        ON nndss_current.reporting_area = nndss_raw.reporting_area
        AND nndss_current.current_mmwr_year = nndss_raw.current_mmwr_year
        AND nndss_current.mmwr_week = nndss_raw.mmwr_week
        AND nndss_current.label = nndss_raw.label
    WHERE
        nndss_raw.label IS NULL
)
DELETE FROM nndss_current
USING delete_me
WHERE
    nndss_current.reporting_area = delete_me.reporting_area
    AND nndss_current.current_mmwr_year = delete_me.current_mmwr_year
    AND nndss_current.mmwr_week = delete_me.mmwr_week
    AND nndss_current.label = delete_me.label
;
