-- ******* BEGIN PIPELINE FUNCTIONALITY **********

SET search_path TO {{ params.source }};

-- clear old data
DELETE FROM nwss_raw_concentration;

-- load new data
INSERT INTO nwss_raw_concentration
(   key_plot_id,
    report_date,
    pcr_conc_lin,
    normalization)
SELECT
    key_plot_id,
    date,
    pcr_conc_lin,
    normalization
FROM 
    concentration_{{ ds_nodash }}
;

-- Sync Current date with raw data. Separate actions for insert, update, delete

-- First insert new data
INSERT INTO nwss_current_concentration
(
    key_plot_id,
    report_date,
    pcr_conc_lin,
    normalization,
    version_timestamp
)
SELECT
    nwss_raw_concentration.key_plot_id,
    nwss_raw_concentration.report_date,
    nwss_raw_concentration.pcr_conc_lin,
    nwss_raw_concentration.normalization,
    NOW()
FROM
    nwss_raw_concentration
    LEFT JOIN nwss_current_concentration
        ON nwss_current_concentration.key_plot_id = nwss_raw_concentration.key_plot_id
        AND nwss_current_concentration.normalization = nwss_raw_concentration.normalization
        AND nwss_current_concentration.report_date = nwss_raw_concentration.report_date
WHERE
    nwss_current_concentration.key_plot_id IS NULL
;

-- Manage deletes - TBD if they ever happen
-- can this be boiled down to one step in postgres, without a cte?
WITH delete_me AS
(
    SELECT
        nwss_current_concentration.key_plot_id,
        nwss_current_concentration.report_date,
        nwss_current_concentration.normalization
    FROM
        nwss_current_concentration 
        LEFT JOIN nwss_raw_concentration
            ON nwss_current_concentration.key_plot_id = nwss_raw_concentration.key_plot_id
            AND nwss_current_concentration.report_date = nwss_raw_concentration.report_date
            AND nwss_current_concentration.normalization = nwss_raw_concentration.normalization
    WHERE
        nwss_raw_concentration.key_plot_id IS NULL
)
DELETE FROM nwss_current_concentration
USING delete_me
WHERE
    nwss_current_concentration.key_plot_id = delete_me.key_plot_id
    AND nwss_current_concentration.report_date = delete_me.report_date
    AND nwss_current_concentration.normalization = delete_me.normalization
;

-- Manage updates
UPDATE nwss_current_concentration
SET
    -- key_plot_id = nwss_raw_concentration.key_plot_id,
    -- report_date = nwss_raw_concentration.report_date, 
    pcr_conc_lin = nwss_raw_concentration.pcr_conc_lin,
    -- normalization = nwss_raw_concentration.normalization,
    version_timestamp = NOW()
FROM 
    nwss_raw_concentration
WHERE
    nwss_current_concentration.key_plot_id = nwss_raw_concentration.key_plot_id
    AND nwss_current_concentration.report_date = nwss_raw_concentration.report_date
    AND nwss_current_concentration.normalization = nwss_raw_concentration.normalization
    AND nwss_current_concentration.pcr_conc_lin <> nwss_raw_concentration.pcr_conc_lin
;