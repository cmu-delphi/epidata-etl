DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
-- Use numerator and denominator to calculate percent
-- positiviity, sample size, and standard error.
WITH tbl_w_rand_cols as (
    SELECT
    signal,
    geo_type,
    geo_value,
    age_group,
    fill_method,
    time_value,
    -- To mask market share information, we will report standard error instead of sample size.
    -- We will also adjust values as follows:
    --      Draw a number S1 uniformly at random from [0.98, 1.02]
    --      Instead of raw percent positive, publish percentage*S1
    --      Similarly, draw a different number S2 uniformly at random from [0.98, 1.02]
    --      Instead of the raw stderr, publish stderr*S2
    -- RANDOM drawns numbers from 0-1, so scale range and re-center around 1.0.
    ((4 * RANDOM() - 2) + 100) / 100 as perc_rand_factor,
    ((4 * RANDOM() - 2) + 100) / 100 as stderr_rand_factor,
    -- Use this approach to calculate percent positive and standard errors:
    -- https://cmu-delphi.github.io/delphi-epidata/api/covidcast-signals/fb-survey.html#adjusting-other-percentage-estimators
    ({{ params.value_col }} + 0.5) / ({{ params.reference_col }} + 1) as raw_pct,
    {{ params.reference_col }}
    FROM {{ params.source }}.{{ params.from_table_name }}
),
tbl_w_clipped_pct AS (
    SELECT
    *,
    -- DP noise lands on the numerator only, so for a low-volume signal/geo the
    -- noised numerator can swing raw_pct far outside [0, 1] (even negative) --
    -- clip to the valid proportion range before publishing. This is the final
    -- post-process step, after all geo-aggregation, so it can't bias upstream
    -- sums; it only affects what's actually reported.
    LEAST(GREATEST(raw_pct, 0), 1) as clipped_pct
    FROM tbl_w_rand_cols
)
SELECT
    signal,
    geo_type,
    geo_value,
    age_group,
    fill_method,
    time_value,
    clipped_pct * 100.0 * perc_rand_factor as value,
    -- Use this approach to calculate percent positive and standard errors:
    -- https://cmu-delphi.github.io/delphi-epidata/api/covidcast-signals/fb-survey.html#adjusting-other-percentage-estimators
    -- To prevent observations and standard errors from being zero, we add a pseudo-observation of 1/2 with weight 1/n.
    -- This psuedo-observation can be thought of as equivalent to using a Bayesian estimate of the proportion, with a Jeffreys prior.
    -- clipped_pct is already in [0, 1], so clipped_pct*(1-clipped_pct) can't be negative here;
    -- kept as GREATEST(..., 0) defensively in case of float rounding at the 0/1 boundary.
    SQRT(GREATEST(clipped_pct * (1 - clipped_pct), 0) / ({{ params.reference_col }} + 1)) * 100.0 * stderr_rand_factor as se
FROM tbl_w_clipped_pct;
