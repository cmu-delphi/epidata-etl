-- One row per raw test record: clean zip/age/date/result fields. Deliberately
-- does not touch Facility/City/State/County/FacilityType/SCO*/CLN/CSN/
-- InstrType/Result1/Result2/Result3 -- none of these are read by the actual
-- covidcast-indicators transform this is ported from (see
-- INDICATOR_ANALYSIS_SUMMARY.md's "raw schema" note). ResultId/TestNumber ARE
-- carried through now (previously excluded here too) -- accumulate_raw_records.sql
-- needs result_id as the dedup key when folding this drop into the
-- persistent raw-record table; see constants.py::RAW_RECORDS_TABLE.
DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT
    ResultId AS result_id,
    TestNumber AS test_number,
    '{{ params.assay }}' AS assay,
    DeviceSerNum AS device_id,
    -- zip5: strip any ZIP+4 suffix / stray characters, keep the first 5 digits.
    LEFT(REGEXP_REPLACE(TRIM(Zip), '[^0-9]', '', 'g'), 5) AS zip5,
    CASE
        WHEN LOWER(TRIM(PatientAge)) = '<1' THEN 0.5
        WHEN LOWER(TRIM(PatientAge)) = '>85' THEN 100
        WHEN TRIM(PatientAge) ~ '^[0-9]+(\.[0-9]+)?$' THEN CAST(TRIM(PatientAge) AS float8)
        ELSE NULL
    END AS age_years,
    CASE
        WHEN LOWER(TRIM(OverallResult)) = 'positive' THEN TRUE
        WHEN LOWER(TRIM(OverallResult)) = 'negative' THEN FALSE
        ELSE NULL  -- invalid/unrecognized result: not positive, but still a valid test record below
    END AS is_positive,
    -- Any non-blank OverallResult (including "invalid") counts as a real test
    -- record for volume purposes -- only truly missing/blank values are excluded.
    (NULLIF(TRIM(OverallResult), '') IS NOT NULL) AS is_valid_test,
    -- Receipt-date fix (ported from quartz_covidtest's fix_date()): drop
    -- records where StorageDate predates TestDate (data error); if
    -- StorageDate is >90 days after TestDate, trust StorageDate instead (the
    -- TestDate is presumed stale/wrong), otherwise use TestDate as-is.
    CASE
        WHEN TO_DATE(NULLIF(TRIM(TestDate), ''), 'MM/DD/YYYY') > TO_DATE(NULLIF(TRIM(StorageDate), ''), 'MM/DD/YYYY')
            THEN NULL
        WHEN TO_DATE(NULLIF(TRIM(StorageDate), ''), 'MM/DD/YYYY') - TO_DATE(NULLIF(TRIM(TestDate), ''), 'MM/DD/YYYY') > 90
            THEN TO_DATE(NULLIF(TRIM(StorageDate), ''), 'MM/DD/YYYY')
        ELSE TO_DATE(NULLIF(TRIM(TestDate), ''), 'MM/DD/YYYY')
    END AS time_value
FROM {{ params.source }}.{{ params.from_table_name }}
