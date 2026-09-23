-- Operates on the pivoted all-geo table (one row per (geo_type, geo_value,
-- time_value) with the five wide measure columns), so one pass covers every
-- geo level; geo_type is read from the column rather than a parameter.

-- 1. censor and delete NULLs
-- first remove entries where there aren't enough cases total
DELETE FROM {{ params.pipeline_id }}.{{ params.source_table }}
WHERE denominator < {{ params.censor_threshold }} OR denominator IS NULL;

-- 2. ratio
-- add ratio columns for the targets
ALTER TABLE {{ params.pipeline_id }}.{{ params.source_table }} ADD COLUMN IF NOT EXISTS pct_covid NUMERIC;
ALTER TABLE {{ params.pipeline_id }}.{{ params.source_table }} ADD COLUMN IF NOT EXISTS pct_flu NUMERIC;
ALTER TABLE {{ params.pipeline_id }}.{{ params.source_table }} ADD COLUMN IF NOT EXISTS pct_ari_other NUMERIC;

----------------------------- CORE LOGIC -----------------------------
-- covid is covid_like and the two unknowns during the pandemic
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET pct_covid = (covid_like + flu_like) / denominator * 100
WHERE time_value < '{{ params.covid_includes_unknown_end_date }}';

-- after the worst of the pandemic the unknown codes weren't really used for covid, so covid is just covid_like
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET pct_covid = covid_like / denominator * 100
WHERE time_value >= '{{ params.covid_includes_unknown_end_date }}';

-- unknown (acute lower respiratory infection, unspecified) remains as it was (it just means covid during the covid19 pandemic)
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET pct_ari_other = (mixed + flu_like) / denominator * 100
WHERE time_value >= '{{ params.unknown_signal_start_date }}';

-- flu is flu1
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET pct_flu = flu1 / denominator * 100;
----------------------------- CORE LOGIC -----------------------------


-- 3. insert
-- County rows are the source data; every other geo was summed from counties
-- with missing counties zero-filled (map_count_like.sql), so label them 'zero'.
-- inserting covid_like
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table }} (
    signal, geo_type, geo_value, fill_method, time_value, "value"
)
SELECT 'claims_{{ params.indicator_source }}_pct_claims_covid' as signal, geo_type, geo_value, CASE WHEN geo_type = 'county' THEN 'source' ELSE 'zero' END as fill_method, time_value, pct_covid as val
FROM {{ params.pipeline_id }}.{{ params.source_table }};

-- inserting flu_like
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table }} (
    signal, geo_type, geo_value, fill_method, time_value, "value"
)
SELECT 'claims_{{ params.indicator_source }}_pct_claims_flu' as signal, geo_type, geo_value, CASE WHEN geo_type = 'county' THEN 'source' ELSE 'zero' END as fill_method, time_value, pct_flu as val
FROM {{ params.pipeline_id }}.{{ params.source_table }};

-- inserting unknown
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table }} (
    signal, geo_type, geo_value, fill_method, time_value, "value"
)
SELECT 'claims_{{ params.indicator_source }}_pct_ari_other' as signal, geo_type, geo_value, CASE WHEN geo_type = 'county' THEN 'source' ELSE 'zero' END as fill_method, time_value, pct_ari_other as "value"
FROM {{ params.pipeline_id }}.{{ params.source_table }}
WHERE pct_ari_other IS NOT NULL;
