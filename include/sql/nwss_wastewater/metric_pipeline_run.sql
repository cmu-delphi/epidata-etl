-- ******* BEGIN PIPELINE FUNCTIONALITY **********

SET search_path TO {{ params.source }};

-- clear old data
DELETE FROM nwss_raw_metric;

-- load new data
INSERT INTO nwss_raw_metric
(   wwtp_jurisdiction,
    wwtp_id, -- *
    reporting_jurisdiction, 
    sample_location,
    sample_location_specify,
    key_plot_id, -- *
    county_names,
    county_fips,
    population_served,
    date_start, -- *
    date_end,
    ptc_15d,
    detect_prop_15d,
    percentile,
    sampling_prior,
    first_sample_date)
SELECT
    wwtp_jurisdiction,
    wwtp_id, -- *
    reporting_jurisdiction, 
    sample_location,
    sample_location_specify,
    key_plot_id, -- *
    county_names,
    county_fips,
    population_served,
    date_start, -- *
    date_end,
    ptc_15d,
    detect_prop_15d,
    percentile,
    sampling_prior,
    first_sample_date
FROM 
    metric_{{ ds_nodash }}
;

-- Sync Current date with raw data. Separate actions for insert, update, delete

-- First insert new data
INSERT INTO nwss_current_metric
(
    wwtp_jurisdiction,
    wwtp_id,
    reporting_jurisdiction, 
    sample_location,
    sample_location_specify,
    key_plot_id,
    county_names,
    county_fips,
    population_served,
    date_start,
    date_end,
    ptc_15d,
    detect_prop_15d,
    percentile,
    sampling_prior,
    first_sample_date,
    version_timestamp
)
SELECT
    nwss_raw_metric.wwtp_jurisdiction,
    nwss_raw_metric.wwtp_id,
    nwss_raw_metric.reporting_jurisdiction, 
    nwss_raw_metric.sample_location,
    nwss_raw_metric.sample_location_specify,
    nwss_raw_metric.key_plot_id,
    nwss_raw_metric.county_names,
    nwss_raw_metric.county_fips,
    nwss_raw_metric.population_served,
    nwss_raw_metric.date_start,
    nwss_raw_metric.date_end,
    nwss_raw_metric.ptc_15d,
    nwss_raw_metric.detect_prop_15d,
    nwss_raw_metric.percentile,
    nwss_raw_metric.sampling_prior,
    nwss_raw_metric.first_sample_date,
    NOW()
FROM
    nwss_raw_metric
    LEFT JOIN nwss_current_metric
        ON nwss_current_metric.wwtp_id = nwss_raw_metric.wwtp_id
        AND nwss_current_metric.key_plot_id = nwss_raw_metric.key_plot_id
        AND nwss_current_metric.date_start = nwss_raw_metric.date_start
WHERE
    nwss_current_metric.wwtp_id IS NULL
;

-- Manage deletes - TBD if they ever happen
-- can this be boiled down to one step in postgres, without a cte?
WITH delete_me AS
(
    SELECT
        nwss_current_metric.wwtp_id,
        nwss_current_metric.key_plot_id,
        nwss_current_metric.date_start
    FROM
        nwss_current_metric 
        LEFT JOIN nwss_raw_metric
            ON nwss_current_metric.wwtp_id = nwss_raw_metric.wwtp_id
            AND nwss_current_metric.key_plot_id = nwss_raw_metric.key_plot_id
            AND nwss_current_metric.date_start = nwss_raw_metric.date_start
    WHERE
        nwss_raw_metric.wwtp_id IS NULL
)
DELETE FROM nwss_current_metric
USING delete_me
WHERE
    nwss_current_metric.wwtp_id = delete_me.wwtp_id
    AND nwss_current_metric.key_plot_id = delete_me.key_plot_id
    AND nwss_current_metric.date_start = delete_me.date_start
;

-- Manage updates
UPDATE nwss_current_metric
SET
    wwtp_jurisdiction = nwss_raw_metric.wwtp_jurisdiction,
    -- wwtp_id, -- *
    reporting_jurisdiction = nwss_raw_metric.reporting_jurisdiction, 
    sample_location = nwss_raw_metric.sample_location,
    sample_location_specify = nwss_raw_metric.sample_location_specify,
    -- key_plot_id, -- *
    county_names = nwss_raw_metric.county_names,
    county_fips = nwss_raw_metric.county_fips,
    population_served = nwss_raw_metric.population_served,
    -- date_start, -- *
    date_end = nwss_raw_metric.date_end, -- should I be part of the primary key?
    ptc_15d = nwss_raw_metric.ptc_15d,
    detect_prop_15d = nwss_raw_metric.detect_prop_15d,
    percentile = nwss_raw_metric.percentile,
    sampling_prior = nwss_raw_metric.sampling_prior,
    first_sample_date = nwss_raw_metric.first_sample_date,
    version_timestamp = NOW()
FROM 
    nwss_raw_metric
WHERE
    nwss_current_metric.wwtp_id = nwss_raw_metric.wwtp_id
    AND nwss_current_metric.key_plot_id = nwss_raw_metric.key_plot_id
    AND nwss_current_metric.date_start = nwss_raw_metric.date_start
    AND 
    (
        -- do these comparisons need to be precise or do we need to do slightly different comparison?
        -- discuss with David!!!
        nwss_current_metric.wwtp_jurisdiction <> nwss_raw_metric.wwtp_jurisdiction
        OR nwss_current_metric.reporting_jurisdiction <> nwss_raw_metric.reporting_jurisdiction
        OR nwss_current_metric.sample_location <> nwss_raw_metric.sample_location
        OR nwss_current_metric.sample_location_specify <> nwss_raw_metric.sample_location_specify
        OR nwss_current_metric.county_names <> nwss_raw_metric.county_names
        OR nwss_current_metric.county_fips <> nwss_raw_metric.county_fips
        OR nwss_current_metric.population_served <> nwss_raw_metric.population_served
        OR nwss_current_metric.date_end <> nwss_raw_metric.date_end
        OR nwss_current_metric.ptc_15d <> nwss_raw_metric.ptc_15d
        OR nwss_current_metric.percentile <> nwss_raw_metric.percentile
        OR nwss_current_metric.sampling_prior <> nwss_raw_metric.sampling_prior
        OR nwss_current_metric.first_sample_date <> nwss_raw_metric.first_sample_date
    )
;
