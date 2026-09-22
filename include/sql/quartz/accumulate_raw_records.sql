-- Fold this run's own normalized rows into the persistent raw-record table.
-- ON CONFLICT (result_id) DO NOTHING: a record, once seen, never changes --
-- new drops only ever add rows here, never touch existing ones (see
-- constants.py::RAW_RECORDS_TABLE for why result_id is the dedup key).
-- result_id IS NOT NULL guards against a row where the raw CSV's ResultId
-- was blank -- shouldn't happen in practice, but a NULL can't dedupe against
-- itself under a PRIMARY KEY the way a real value can (NULL <> NULL), so
-- excluding it here is safer than letting one bad row silently duplicate.
INSERT INTO {{ params.source }}.{{ params.raw_records_table }}
    (result_id, assay, device_id, test_number, zip5, age_years, is_positive, is_valid_test, time_value)
SELECT result_id, assay, device_id, test_number, zip5, age_years, is_positive, is_valid_test, time_value
FROM {{ params.source }}.{{ params.norm_table_name }}
WHERE result_id IS NOT NULL
ON CONFLICT (result_id) DO NOTHING;
