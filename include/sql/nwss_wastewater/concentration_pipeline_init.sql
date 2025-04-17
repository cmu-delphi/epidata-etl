-- TODO add primary keys back in. They were failing on the insert, so we likely didn't have the right ones

CREATE SCHEMA IF NOT EXISTS {{ params.source }};
SET search_path TO {{ params.source }};

DROP TABLE IF EXISTS nwss_raw_concentration;
DROP TABLE IF EXISTS nwss_current_concentration;
DROP TABLE IF EXISTS nwss_archived_versions_concentration;
--DELETE FROM nwss_raw_concentration;

-- ******* BEGIN TABLE SETUP **********

-- CREATE TABLE FOR RAW DATA IF NECESSARY
CREATE TABLE IF NOT EXISTS nwss_raw_concentration (
    key_plot_id text,
    report_date date,
    pcr_conc_lin float,
    normalization varchar(54)

    -- PRIMARY KEY (key_plot_id, report_date)
)
;

CREATE TABLE IF NOT EXISTS nwss_current_concentration (
    key_plot_id text,
    report_date date,
    pcr_conc_lin float,
    normalization varchar(54),

    version_timestamp timestamp -- nomenclature?
    -- PRIMARY KEY (key_plot_id, report_date)
)
;

-- Note that we could introduce actual version numbers here
CREATE TABLE IF NOT EXISTS nwss_archived_versions_concentration (
    key_plot_id text,
    report_date date,
    pcr_conc_lin float,
    normalization varchar(54),
    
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
    -- PRIMARY KEY (key_plot_id, report_date)
)
;
-- ******* END TABLE SETUP **********

-- ******* BEGIN TRIGGER SETUP **********

-- Function for managing inserts on nwss_current_concentration, which leads to inserts into nwss_archived_versions_concentration
CREATE OR REPLACE FUNCTION archive_nwss_concentration_insert()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    -- on an insert into nwss_current_concentration, we want to insert a new, open record into nwss_archived_versions_concentration
    BEGIN
        INSERT INTO nwss_archived_versions_concentration
        (
            key_plot_id,
            report_date,
            pcr_conc_lin,
            normalization,
            opening_operation,
            closing_operation,
            opening_timestamp,
            closing_timestamp,
            version_timestamp
        )
        VALUES
        (
            NEW.key_plot_id,
            NEW.report_date,
            NEW.pcr_conc_lin,
            NEW.normalization,
            'INSERT',
            '',
            NOW(),
            NULL,
            NOW()
        );
        
        RETURN NEW;
    END;
$$;

-- Trigger on nwss_current_concentration, data tracked in nwss_archived_versions_concentration
CREATE TRIGGER nwss_concentration_before_insert
BEFORE INSERT
ON nwss_current_concentration
FOR EACH ROW
EXECUTE FUNCTION archive_nwss_concentration_insert();

-- Function for managing deletes on nwss_current_concentration, which leads to closing rows in nwss_archived_versions_concentration
CREATE OR REPLACE FUNCTION archive_nwss_concentration_delete()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    -- On a delete, we want to close matching records in nwss_archived_versions_concentration
    BEGIN

        UPDATE nwss_archived_versions_concentration
        SET
            closing_operation = 'DELETE',
            closing_timestamp = NOW(),
            version_timestamp = NOW()
        WHERE
            nwss_archived_versions_concentration.key_plot_id = OLD.key_plot_id
            AND nwss_archived_versions_concentration.report_date = OLD.report_date
            AND nwss_archived_versions_concentration.normalization = OLD.normalization
        ;
        
        RETURN OLD;
    END;
$$;

CREATE TRIGGER nwss_concentration_after_delete
AFTER DELETE
ON nwss_current_concentration
FOR EACH ROW
EXECUTE FUNCTION archive_nwss_concentration_delete();

/* 
    Function for managing updates on nwss_current_concentration, which leads to two things
    1. We close off the old version
    2. We insert the new version

    TBD: would it be better to run the delete & insert functions here, instead of having a function which 
    combines the two?
*/
CREATE OR REPLACE FUNCTION archive_nwss_concentration_update()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    BEGIN

        -- Close off the old version
        UPDATE nwss_archived_versions_concentration
        SET
            closing_operation = 'UPDATE',
            closing_timestamp = NOW(),
            version_timestamp = NOW()
        WHERE
            nwss_archived_versions_concentration.key_plot_id = OLD.key_plot_id
            AND nwss_archived_versions_concentration.report_date = OLD.report_date
            AND nwss_archived_versions_concentration.normalization = OLD.normalization
        ;

        -- Insert the new version into nwss_archived_versions_concentration
        INSERT INTO nwss_archived_versions_concentration
        (
            key_plot_id,
            report_date,
            pcr_conc_lin,
            normalization,
            opening_operation,
            closing_operation,
            opening_timestamp,
            closing_timestamp,
            version_timestamp
        )
        VALUES
        (
            NEW.key_plot_id,
            NEW.report_date,
            NEW.pcr_conc_lin,
            NEW.normalization,
            'UPDATE',
            '',
            NOW(),
            NULL,
            NOW()
        );
        
        RETURN NEW;
    END;
$$;

CREATE TRIGGER nwss_concentration_before_update
BEFORE UPDATE
ON nwss_current_concentration
FOR EACH ROW
EXECUTE FUNCTION archive_nwss_concentration_update();
-- ******* END TRIGGER SETUP **********