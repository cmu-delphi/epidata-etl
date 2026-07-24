DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
-- Divide numerator by denominator to get percent positivity, and attach a
-- Wilson score confidence interval (ci_lower, ci_upper).
--
-- The interval is the Wilson score interval (z = 1.645, a 90% level), matching
-- the sleepcycle pipeline (include/sql/sleepcycle/postprocess_to_percent.sql).
-- Wilson is asymmetric and well-behaved near 0/1 and for small n, so we publish
-- the two bounds directly rather than a single symmetric SE. Solving the score
-- equation (prop - p)^2 = z^2 * p(1-p)/n for p gives, with n = denom:
--   center = ( prop + z^2/(2n) ) / ( 1 + z^2/n )
--   margin = z * sqrt( prop*(1-prop)/n + z^2/(4n^2) ) / ( 1 + z^2/n )
--   ci_lower = clip(center - margin, 0, 1) ,  ci_upper = clip(center + margin, 0, 1)
-- Ref: https://en.wikipedia.org/wiki/Binomial_proportion_confidence_interval#Wilson_score_interval
--
-- Publishing CI bounds replaced the earlier masked Jeffreys SE: the SE (and its
-- S1/S2 random masking, which existed to hide market-share/sample-size info)
-- was dropped in favor of exact values, on the grounds that disclosure
-- protection is the DP noise step's job, not ad-hoc masking here.
--
-- Rows with denom <= 0 are dropped, not published: Wilson is undefined at n = 0,
-- and a zero-denominator percent is meaningless anyway.
WITH tbl_w_clipped_pct AS (
    SELECT
    signal,
    geo_type,
    geo_value,
    age_group,
    fill_method,
    time_value,
    {{ params.reference_col }},
    -- The numerator can exceed the denominator only through upstream
    -- artifacts (it is a subset count at the source), so clip the proportion
    -- to [0, 1] before publishing. This is the final post-process step, after
    -- all geo-aggregation, so it can't bias upstream sums; it only affects
    -- what's actually reported.
    LEAST(GREATEST({{ params.value_col }} / {{ params.reference_col }}, 0), 1) as clipped_pct
    FROM {{ params.source }}.{{ params.from_table_name }}
    WHERE {{ params.reference_col }} > 0
),
tbl_w_wilson AS (
    SELECT
    *,
    -- Wilson score interval, z = 1.645 (90%); see header.
    (clipped_pct + POWER(1.645, 2) / (2.0 * {{ params.reference_col }}))
        / (1.0 + POWER(1.645, 2) / {{ params.reference_col }}) as center,
    -- clipped_pct is already in [0, 1], so clipped_pct*(1-clipped_pct) can't be
    -- negative here; kept as GREATEST(..., 0) defensively in case of float
    -- rounding at the 0/1 boundary.
    1.645 * SQRT(
        GREATEST(clipped_pct * (1 - clipped_pct), 0) / {{ params.reference_col }}
        + POWER(1.645, 2) / (4.0 * POWER({{ params.reference_col }}, 2))
    ) / (1.0 + POWER(1.645, 2) / {{ params.reference_col }}) as margin
    FROM tbl_w_clipped_pct
)
SELECT
    signal,
    geo_type,
    geo_value,
    age_group,
    fill_method,
    time_value,
    clipped_pct * 100.0 as value,
    -- Exact Wilson bounds are mathematically within [0, 1] (they are roots of a
    -- quadratic in p over that range); the clip is defensive against float
    -- rounding at the boundaries.
    GREATEST(center - margin, 0) * 100.0 as ci_lower,
    LEAST(center + margin, 1) * 100.0 as ci_upper
FROM tbl_w_wilson;
