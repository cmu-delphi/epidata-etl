-- 1. censor and delete NULLs
-- first remove entries where there aren't enough cases total
DELETE FROM {{ params.pipeline_id }}.{{ params.source_table }}
WHERE denominator < {{ params.censor_threshold }} OR denominator IS NULL;

-- 2. ratio
-- add ratio columns for the targets
ALTER TABLE {{ params.pipeline_id }}.{{ params.source_table }} ADD COLUMN IF NOT EXISTS covid_ratio NUMERIC;
ALTER TABLE {{ params.pipeline_id }}.{{ params.source_table }} ADD COLUMN IF NOT EXISTS flu_ratio NUMERIC;
ALTER TABLE {{ params.pipeline_id }}.{{ params.source_table }} ADD COLUMN IF NOT EXISTS ari_lower_nos NUMERIC;

----------------------------- CORE LOGIC -----------------------------
-- covid is covid_like and the two unknowns during the pandemic
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET covid_ratio = (covid_like + flu_like) / denominator
WHERE time_value < '{{ params.covid_includes_unknown_end_date }}';

-- after the worst of the pandemic the unknown codes weren't really used for covid, so covid is just covid_like
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET covid_ratio = covid_like / denominator
WHERE time_value >= '{{ params.covid_includes_unknown_end_date }}';

-- unknown (acute lower respiratory infection, unspecified) remains as it was (it just means covid during the covid19 pandemic)
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET ari_lower_nos = (mixed + flu_like) / denominator
WHERE time_value >= '{{ params.unknown_signal_start_date }}';

-- flu is flu1
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET flu_ratio = flu1 / denominator;
----------------------------- CORE LOGIC -----------------------------


-- 3. insert
-- inserting covid_like
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table }} (
    signal, geo_type, geo_value, fill_method, time_value, "value"
)
SELECT 'covid_ratio' as signal, '{{ params.geo_level }}' as geo_type, geo_value, '{{ params.fill_method }}' as fill_method, time_value, covid_ratio as val
FROM {{ params.pipeline_id }}.{{ params.source_table }};

-- inserting flu_like
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table }} (
    signal, geo_type, geo_value, fill_method, time_value, "value"
)
SELECT 'flu_ratio' as signal, '{{ params.geo_level }}' as geo_type, geo_value, '{{ params.fill_method }}' as fill_method, time_value, flu_ratio as val
FROM {{ params.pipeline_id }}.{{ params.source_table }};

-- inserting unknown
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table }} (
    signal, geo_type, geo_value, fill_method, time_value, "value"
)
SELECT 'ari_lower_nos' as signal, '{{ params.geo_level }}' as geo_type, geo_value, '{{ params.fill_method }}' as fill_method, time_value, ari_lower_nos as "value"
FROM {{ params.pipeline_id }}.{{ params.source_table }}
WHERE ari_lower_nos IS NOT NULL;
