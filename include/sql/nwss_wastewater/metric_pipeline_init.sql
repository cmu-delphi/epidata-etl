CREATE SCHEMA if not exists {{ params.source }};
SET search_path TO {{ params.source }};

DROP TABLE IF EXISTS nwss_raw_metric;
DROP TABLE IF EXISTS nwss_current_metric;
DROP TABLE IF EXISTS nwss_archived_versions_metric;
--DELETE FROM nwss_raw_metric;

-- ******* BEGIN TABLE SETUP **********

-- CREATE TABLE FOR RAW DATA IF NECESSARY
CREATE TABLE IF NOT EXISTS nwss_raw_metric (
    wwtp_jurisdiction varchar(100),
    wwtp_id varchar(100),
    reporting_jurisdiction varchar(100), 
    sample_location varchar(100),
    sample_location_specify varchar(100),
    key_plot_id varchar(100),
    county_names varchar(100),
    county_fips varchar(200),
    population_served int,
    date_start date,
    date_end date,
    ptc_15d float,
    detect_prop_15d float,
    percentile float,
    sampling_prior varchar(10),
    first_sample_date date

    -- PRIMARY KEY (wwtp_id, key_plot_id, date_start)
)
;

CREATE TABLE IF NOT EXISTS nwss_current_metric (
    wwtp_jurisdiction varchar(100),
    wwtp_id varchar(100), -- *
    reporting_jurisdiction varchar(100), 
    sample_location varchar(100),
    sample_location_specify varchar(100),
    key_plot_id varchar(100), -- *
    county_names varchar(100),
    county_fips varchar(200),
    population_served int,
    date_start date, -- *
    date_end date,
    ptc_15d float,
    detect_prop_15d float,
    percentile float,
    sampling_prior varchar(10),
    first_sample_date date,

    version_timestamp timestamp -- nomenclature?
    -- PRIMARY KEY (wwtp_id, key_plot_id, date_start)
)
;

-- Note that we could introduce actual version numbers here
CREATE TABLE IF NOT EXISTS nwss_archived_versions_metric (
    wwtp_jurisdiction varchar(100),
    wwtp_id varchar(100), -- *
    reporting_jurisdiction varchar(100), 
    sample_location varchar(100),
    sample_location_specify varchar(100),
    key_plot_id varchar(100), -- *
    county_names varchar(100),
    county_fips varchar(200),
    population_served int,
    date_start date, -- *
    date_end date,
    ptc_15d float,
    detect_prop_15d float,
    percentile float,
    sampling_prior varchar(10),
    first_sample_date date,
    
    /*
        WRT triggers: 
            on an insert, a version is *opened*
            on a delete, the previous version is *closed*
            on an update, the previous version is *closed* and a new version is *opened*
    */
    opening_operation varchar(10), -- Should always be 'Create' or 'Update'
    closing_operation varchar(10), -- if empty, should be current version; otherwise 'Update' or 'Delete'
    -- Confusing to keep using version.
    -- are we using version, 
    opening_timestamp timestamp,
    closing_timestamp timestamp, -- if blank, should be current version

    -- confusing, and do we even need it? Also, could be a computed column.
    version_timestamp timestamp -- time of latest update to this entry in the table
    -- PRIMARY KEY (wwtp_id, key_plot_id, date_start, opening_timestamp)
)
;
-- ******* END TABLE SETUP **********

-- ******* BEGIN TRIGGER SETUP **********

-- Function for managing inserts on nwss_current_metric, which leads to inserts into nwss_archived_versions_metric
CREATE OR REPLACE FUNCTION archive_nwss_metric_insert()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    -- on an insert into nwss_current_metric, we want to insert a new, open record into nwss_archived_versions_metric
    BEGIN
        INSERT INTO nwss_archived_versions_metric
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
            opening_operation,
            closing_operation,
            opening_timestamp,
            closing_timestamp,
            version_timestamp
        )
        VALUES
        (
            NEW.wwtp_jurisdiction,
            NEW.wwtp_id,
            NEW.reporting_jurisdiction,
            NEW.sample_location,
            NEW.sample_location_specify,
            NEW.key_plot_id,
            NEW.county_names,
            NEW.county_fips,
            NEW.population_served,
            NEW.date_start,
            NEW.date_end,
            NEW.ptc_15d,
            NEW.detect_prop_15d,
            NEW.percentile,
            NEW.sampling_prior,
            NEW.first_sample_date,
            'INSERT',
            '',
            NOW(),
            NULL,
            NOW()
        );
        
        RETURN NEW;
    END;
$$;

-- Trigger on nwss_current_metric, data tracked in nwss_archived_versions_metric
CREATE TRIGGER nwss_metric_before_insert
BEFORE INSERT
ON nwss_current_metric
FOR EACH ROW
EXECUTE FUNCTION archive_nwss_metric_insert();

-- Function for managing deletes on nwss_current_metric, which leads to closing rows in nwss_archived_versions_metric
CREATE OR REPLACE FUNCTION archive_nwss_metric_delete()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    -- On a delete, we want to close matching records in nwss_archived_versions_metric
    BEGIN

        UPDATE nwss_archived_versions_metric
        SET
            closing_operation = 'DELETE',
            closing_timestamp = NOW(),
            version_timestamp = NOW()
        WHERE
            nwss_archived_versions_metric.wwtp_id = OLD.wwtp_id
            AND nwss_archived_versions_metric.key_plot_id = OLD.key_plot_id
            AND nwss_archived_versions_metric.date_start = OLD.date_start
        ;
        
        RETURN OLD;
    END;
$$;

CREATE TRIGGER nwss_metric_after_delete
AFTER DELETE
ON nwss_current_metric
FOR EACH ROW
EXECUTE FUNCTION archive_nwss_metric_delete();

/* 
    Function for managing updates on nwss_current_metric, which leads to two things
    1. We close off the old version
    2. We insert the new version

    TBD: would it be better to run the delete & insert functions here, instead of having a function which 
    combines the two?
*/
CREATE OR REPLACE FUNCTION archive_nwss_metric_update()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    BEGIN

        -- Close off the old version
        UPDATE nwss_archived_versions_metric
        SET
            closing_operation = 'UPDATE',
            closing_timestamp = NOW(),
            version_timestamp = NOW()
        WHERE
            nwss_archived_versions_metric.wwtp_id = OLD.wwtp_id
            AND nwss_archived_versions_metric.key_plot_id = OLD.key_plot_id
            AND nwss_archived_versions_metric.date_start = OLD.date_start
        ;

        -- Insert the new version into nwss_archived_versions_metric
        INSERT INTO nwss_archived_versions_metric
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
            opening_operation,
            closing_operation,
            opening_timestamp,
            closing_timestamp,
            version_timestamp
        )
        VALUES
        (
            NEW.wwtp_jurisdiction,
            NEW.wwtp_id,
            NEW.reporting_jurisdiction,
            NEW.sample_location,
            NEW.sample_location_specify,
            NEW.key_plot_id,
            NEW.county_names,
            NEW.county_fips,
            NEW.population_served,
            NEW.date_start,
            NEW.date_end,
            NEW.ptc_15d,
            NEW.detect_prop_15d,
            NEW.percentile,
            NEW.sampling_prior,
            NEW.first_sample_date,
            'UPDATE',
            '',
            NOW(),
            NULL,
            NOW()
        );
        
        RETURN NEW;
    END;
$$;

CREATE TRIGGER nwss_metric_before_update
BEFORE UPDATE
ON nwss_current_metric
FOR EACH ROW
EXECUTE FUNCTION archive_nwss_metric_update();
-- ******* END TRIGGER SETUP **********