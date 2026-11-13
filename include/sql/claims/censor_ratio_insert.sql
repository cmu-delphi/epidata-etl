-- Operates on the smoothed wide all-geo table (one row per (geo_type, geo_value,
-- time_value) with the five wide measure columns), so one pass covers every
-- geo level; geo_type is read from the column rather than a parameter.

-- 1. Censor low-denominator rows and NULLs.
DELETE FROM {{ params.pipeline_id }}.{{ params.source_table }}
WHERE denominator < {{ params.censor_threshold }} OR denominator IS NULL;

-- 2. Add the ratio columns for the target signals.
ALTER TABLE {{ params.pipeline_id }}.{{ params.source_table }} ADD COLUMN IF NOT EXISTS pct_covid NUMERIC;
ALTER TABLE {{ params.pipeline_id }}.{{ params.source_table }} ADD COLUMN IF NOT EXISTS pct_flu NUMERIC;
ALTER TABLE {{ params.pipeline_id }}.{{ params.source_table }} ADD COLUMN IF NOT EXISTS pct_ari_other NUMERIC;

----------------------------- CORE LOGIC -----------------------------
-- During the pandemic, covid is covid_like plus flu_like, one of the two unknown-code
-- columns (the other, mixed, feeds ari_other below).
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET pct_covid = (covid_like + flu_like) / denominator * 100
WHERE time_value < '{{ params.covid_includes_unknown_end_date }}';

-- After the worst of the pandemic, the unknown codes stopped standing in for
-- covid, so covid is covid_like alone.
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET pct_covid = covid_like / denominator * 100
WHERE time_value >= '{{ params.covid_includes_unknown_end_date }}';

-- ari_other keeps the unknown codes (acute lower respiratory infection,
-- unspecified), which meant covid during the pandemic.
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET pct_ari_other = (mixed + flu_like) / denominator * 100
WHERE time_value >= '{{ params.unknown_signal_start_date }}';

-- flu is flu1 alone.
UPDATE {{ params.pipeline_id }}.{{ params.source_table }}
SET pct_flu = flu1 / denominator * 100;
----------------------------- CORE LOGIC -----------------------------


-- 3. Insert one long row per signal.
-- County and hrr rows are the source data: each raw row is one county-hrr
-- intersection cell, and normalize_claims.sql sums those cells by either
-- column without a crosswalk. Every other geo was summed from counties with
-- missing counties imputed with the local average (map_count_like_fill_ave.sql),
-- so label them 'ave'. source_geos_sql is the quoted SOURCE_GEOS list.
INSERT INTO {{ params.pipeline_id }}.{{ params.long_table }} (
    signal, geo_type, geo_value, fill_method, delphi_derived, time_value, "value"
)
SELECT 'claims_{{ params.indicator_source }}_pct_claims_covid' as signal, geo_type, geo_value, CASE WHEN geo_type IN ({{ params.source_geos_sql }}) THEN 'source' ELSE 'ave' END as fill_method, geo_type NOT IN ({{ params.source_geos_sql }}) as delphi_derived, time_value, pct_covid as val
FROM {{ params.pipeline_id }}.{{ params.source_table }};

INSERT INTO {{ params.pipeline_id }}.{{ params.long_table }} (
    signal, geo_type, geo_value, fill_method, delphi_derived, time_value, "value"
)
SELECT 'claims_{{ params.indicator_source }}_pct_claims_flu' as signal, geo_type, geo_value, CASE WHEN geo_type IN ({{ params.source_geos_sql }}) THEN 'source' ELSE 'ave' END as fill_method, geo_type NOT IN ({{ params.source_geos_sql }}) as delphi_derived, time_value, pct_flu as val
FROM {{ params.pipeline_id }}.{{ params.source_table }};

INSERT INTO {{ params.pipeline_id }}.{{ params.long_table }} (
    signal, geo_type, geo_value, fill_method, delphi_derived, time_value, "value"
)
SELECT 'claims_{{ params.indicator_source }}_pct_ari_other' as signal, geo_type, geo_value, CASE WHEN geo_type IN ({{ params.source_geos_sql }}) THEN 'source' ELSE 'ave' END as fill_method, geo_type NOT IN ({{ params.source_geos_sql }}) as delphi_derived, time_value, pct_ari_other as "value"
FROM {{ params.pipeline_id }}.{{ params.source_table }}
WHERE pct_ari_other IS NOT NULL;
