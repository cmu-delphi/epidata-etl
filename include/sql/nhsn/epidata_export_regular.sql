SELECT
    'nhsn' as source,
    'confirmed_admissions_covid_ew' as signal,
    CASE WHEN geo_id = 'usa' THEN 'nation'
         WHEN geo_type = 'state_abbr' THEN 'state'
    ELSE geo_type END as geo_type,
    geo_id as geo_value,
    REPLACE(LEFT(CAST(time_value AS VARCHAR), 10), '-' , '') as time_value,
    val as value,
    NULL as sample_size,
    NULL as se
FROM {{ params.schema_name }}.confirmed_admissions_covid_ew
WHERE geo_id NOT LIKE 'region%'
UNION
SELECT
    'nhsn' as source,
    'confirmed_admissions_flu_ew' as signal,
    CASE WHEN geo_id = 'usa' THEN 'nation'
         WHEN geo_type = 'state_abbr' THEN 'state'
    ELSE geo_type END as geo_type,
    geo_id as geo_value,
    REPLACE(LEFT(CAST(time_value AS VARCHAR), 10), '-' , '') as time_value,
    val as value,
    NULL as sample_size,
    NULL as se
FROM {{ params.schema_name }}.confirmed_admissions_flu_ew
WHERE geo_id NOT LIKE 'region%'
UNION
SELECT
    'nhsn' as source,
    'confirmed_admissions_rsv_ew' as signal,
    CASE WHEN geo_id = 'usa' THEN 'nation'
         WHEN geo_type = 'state_abbr' THEN 'state'
    ELSE geo_type END as geo_type,
    geo_id as geo_value,
    REPLACE(LEFT(CAST(time_value AS VARCHAR), 10), '-' , '') as time_value,
    val as value,
    NULL as sample_size,
    NULL as se
FROM {{ params.schema_name }}.confirmed_admissions_rsv_ew
WHERE geo_id NOT LIKE 'region%'
UNION
SELECT
    'nhsn' as source,
    'hosprep_confirmed_admissions_covid_ew' as signal,
    CASE WHEN geo_id = 'usa' THEN 'nation'
         WHEN geo_type = 'state_abbr' THEN 'state'
    ELSE geo_type END as geo_type,
    geo_id as geo_value,
    REPLACE(LEFT(CAST(time_value AS VARCHAR), 10), '-' , '') as time_value,
    val as value,
    NULL as sample_size,
    NULL as se
FROM {{ params.schema_name }}.hosprep_confirmed_admissions_covid_ew
WHERE geo_id NOT LIKE 'region%'
UNION
SELECT
    'nhsn' as source,
    'hosprep_confirmed_admissions_flu_ew' as signal,
    CASE WHEN geo_id = 'usa' THEN 'nation'
         WHEN geo_type = 'state_abbr' THEN 'state'
    ELSE geo_type END as geo_type,
    geo_id as geo_value,
    REPLACE(LEFT(CAST(time_value AS VARCHAR), 10), '-' , '') as time_value,
    val as value,
    NULL as sample_size,
    NULL as se
FROM {{ params.schema_name }}.hosprep_confirmed_admissions_flu_ew
WHERE geo_id NOT LIKE 'region%'
UNION
SELECT
    'nhsn' as source,
    'hosprep_confirmed_admissions_rsv_ew' as signal,
    CASE WHEN geo_id = 'usa' THEN 'nation'
         WHEN geo_type = 'state_abbr' THEN 'state'
    ELSE geo_type END as geo_type,
    geo_id as geo_value,
    REPLACE(LEFT(CAST(time_value AS VARCHAR), 10), '-' , '') as time_value,
    val as value,
    NULL as sample_size,
    NULL as se
FROM {{ params.schema_name }}.hosprep_confirmed_admissions_rsv_ew
WHERE geo_id NOT LIKE 'region%'
