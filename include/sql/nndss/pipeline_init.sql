-- Initial Cleanup
create schema if not exists {{ params.source }};
SET search_path TO {{ params.source }};

DROP TABLE IF EXISTS nndss_raw;
DROP TABLE IF EXISTS nndss_current;
DROP TABLE IF EXISTS nndss_versioned;

-- *** BEGIN CREATE TABLES ***

CREATE TABLE IF NOT EXISTS nndss_raw (
    -- Reporting Area	Current MMWR Year	MMWR WEEK
    -- Label	Current week	Current week, flag	Previous 52 week Max	Previous 52 weeks Max, flag	Cumulative YTD
    -- Current MMWR Year	Cumulative YTD Current MMWR Year, flag	Cumulative YTD Previous MMWR Year
    -- Cumulative YTD Previous MMWR Year, flag	LOCATION1	LOCATION2	sort_order	geocode
    reporting_area varchar(100),
    current_mmwr_year int,
    mmwr_week int,
    label varchar(200),
    current_week int,
    current_week_flag varchar(10),
    previous_52_week_max int,
    previous_52_week_max_flag varchar(10),
    cumulative_ytd_current_mmwr_year int,
    cumulative_ytd_current_mmwr_year_flag varchar(10),
    cumulative_ytd_previous_mmwr_year int,
    cumulative_ytd_previous_mmwr_year_flag varchar(10),
    location1 varchar(100),
    location2 varchar(100),
    sort_order bigint,
    geocode text,

    PRIMARY KEY (reporting_area, current_mmwr_year, mmwr_week, label)
)
;

CREATE TABLE IF NOT EXISTS nndss_current (
    reporting_area varchar(100),
    current_mmwr_year int,
    mmwr_week int,
    label varchar(200),
    current_week int,
    current_week_flag varchar(10),
    previous_52_week_max int,
    previous_52_week_max_flag varchar(10),
    cumulative_ytd_current_mmwr_year int,
    cumulative_ytd_current_mmwr_year_flag varchar(10),
    cumulative_ytd_previous_mmwr_year int,
    cumulative_ytd_previous_mmwr_year_flag varchar(10),
    location1 varchar(100),
    location2 varchar(100),
    sort_order bigint,
    geocode text,

    PRIMARY KEY (reporting_area, current_mmwr_year, mmwr_week, label)
)
;

CREATE TABLE IF NOT EXISTS nndss_versioned (
    reporting_area varchar(100),
    current_mmwr_year int,
    mmwr_week int,
    label varchar(200),
    current_week int,
    current_week_flag varchar(10),
    previous_52_week_max int,
    previous_52_week_max_flag varchar(10),
    cumulative_ytd_current_mmwr_year int,
    cumulative_ytd_current_mmwr_year_flag varchar(10),
    cumulative_ytd_previous_mmwr_year int,
    cumulative_ytd_previous_mmwr_year_flag varchar(10),
    location1 varchar(100),
    location2 varchar(100),
    sort_order bigint,
    geocode text,

    opening_operation varchar(10), -- Should always be 'Insert' or 'Update'
    closing_operation varchar(10), -- if empty, should be current version; otherwise 'Update' or 'Delete'
    opening_timestamp timestamp,
    closing_timestamp timestamp, -- if blank, should be current version

    PRIMARY KEY (reporting_area, current_mmwr_year, mmwr_week, label, opening_timestamp)
)
;

-- *** END CREATE TABLES ***

-- *** BEGIN CREATE TRIGGERS ***

-- Function for managing inserts
CREATE OR REPLACE FUNCTION nndss_versioned_insert()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    BEGIN

        INSERT INTO nndss_versioned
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
            geocode,

            opening_operation,
            closing_operation,
            opening_timestamp,
            closing_timestamp
        )
        VALUES
        (
            NEW.reporting_area,
            NEW.current_mmwr_year,
            NEW.mmwr_week,
            NEW.label,
            NEW.current_week,
            NEW.current_week_flag,
            NEW.previous_52_week_max,
            NEW.previous_52_week_max_flag,
            NEW.cumulative_ytd_current_mmwr_year,
            NEW.cumulative_ytd_current_mmwr_year_flag,
            NEW.cumulative_ytd_previous_mmwr_year,
            NEW.cumulative_ytd_previous_mmwr_year_flag,
            NEW.location1,
            NEW.location2,
            NEW.sort_order,
            NEW.geocode,

            'INSERT',
            '',
            NOW(),
            NULL
        );

        RETURN NEW;
    END;
$$;

-- Actual trigger for inserts
CREATE TRIGGER nndss_before_insert
BEFORE INSERT
ON nndss_current
FOR EACH ROW
EXECUTE FUNCTION nndss_versioned_insert();

-- Function for managing deletes
CREATE OR REPLACE FUNCTION nndss_versioned_delete()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    -- On a delete, we want to close matching records in nndss_versioned
    BEGIN

        UPDATE
            nndss_versioned
        SET
            closing_operation = 'DELETE',
            closing_timestamp = NOW()
        WHERE
            nndss_versioned.reporting_area = OLD.reporting_area
            AND nndss_versioned.current_mmwr_year = OLD.current_mmwr_year
            AND nndss_versioned.mmwr_week = OLD.mmwr_week
            AND nndss_versioned.label = OLD.label

            AND nndss_versioned.closing_timestamp = NULL
        ;

        RETURN OLD;
    END;
$$;

-- Actual trigger for deletes
CREATE TRIGGER nndss_after_delete
AFTER DELETE
ON nndss_current
FOR EACH ROW
EXECUTE FUNCTION nndss_versioned_delete();

-- Function for managing updates

/*
    Function for managing updates on nndss_current, which leads to two things
    1. We close off the old version
    2. We insert the new version
*/

CREATE OR REPLACE FUNCTION nndss_versioned_update()
RETURNS TRIGGER
LANGUAGE PLPGSQL
AS
$$
    BEGIN

        -- Close off the old version
        UPDATE nndss_versioned
        SET
            closing_operation = 'UPDATE',
            closing_timestamp = NOW()
        WHERE
            nndss_versioned.reporting_area = NEW.reporting_area
            AND nndss_versioned.current_mmwr_year = NEW.current_mmwr_year
            AND nndss_versioned.mmwr_week = NEW.mmwr_week
            AND nndss_versioned.label = NEW.label
            AND nndss_versioned.closing_operation = ''
        ;
        -- reporting_area, current_mmwr_year, mmwr_week, label, opening_timestamp

        INSERT INTO nndss_versioned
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
            geocode,

            opening_operation,
            closing_operation,
            opening_timestamp,
            closing_timestamp
        )
        VALUES
        (
            NEW.reporting_area,
            NEW.current_mmwr_year,
            NEW.mmwr_week,
            NEW.label,
            NEW.current_week,
            NEW.current_week_flag,
            NEW.previous_52_week_max,
            NEW.previous_52_week_max_flag,
            NEW.cumulative_ytd_current_mmwr_year,
            NEW.cumulative_ytd_current_mmwr_year_flag,
            NEW.cumulative_ytd_previous_mmwr_year,
            NEW.cumulative_ytd_previous_mmwr_year_flag,
            NEW.location1,
            NEW.location2,
            NEW.sort_order,
            NEW.geocode,

            'UPDATE',
            '',
            NOW(),
            NULL
        );

        RETURN NEW;

    END;
$$;

-- Actual trigger for managing updates

CREATE TRIGGER nndss_before_update
AFTER UPDATE
ON nndss_current
FOR EACH ROW
EXECUTE FUNCTION nndss_versioned_update();

-- *** END CREATE TRIGGERS ***
