DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE {{ params.source }}.{{ params.to_table_name }} AS
-- Divide numerator by denominator to get percent positivity, and attach a
-- Wilson score confidence interval (ci_lower, ci_upper).
--
-- The interval is the Wilson score interval (z = 1.645, a 90% level), with the
-- DP Laplace noise variance folded into the score equation, matching the
-- sleepcycle pipeline (include/sql/sleepcycle/postprocess_to_percent.sql).
-- Wilson is asymmetric and well-behaved near 0/1 and for small n, so we publish
-- the two bounds directly rather than a single symmetric SE.
--
-- Derivation: the score interval solves (prop - p)^2 = z^2 * Var(p) for p, where
-- the variance carries both the binomial sampling term and the noise term:
--   Var(p) = p(1-p)/n + c ,   c = noise_var / n^2
-- `noise_var` is the count-space variance of the noised numerator, PROPAGATED
-- from the DP step rather than recomputed here from a scale `b`: dp_noise emits
-- noise_var = 2*b^2 per daily county draw, the geo-aggregation and 7-day sum SUM
-- it (independent draws -> variances add; see nickel_geomapping_other_geos /
-- calculate_7d_sums). Dividing the count-space variance by n^2
-- converts it to proportion space, so c = noise_var / n^2 is the noise term.
-- noise_var = 0 (or NULL) for un-noised rows, leaving the plain Wilson interval.
-- Solving the quadratic in p gives, with n = denom:
--   center = ( prop + z^2/(2n) ) / ( 1 + z^2/n )
--   margin = z * sqrt( prop*(1-prop)/n + z^2/(4n^2) + c*(1 + z^2/n) ) / ( 1 + z^2/n )
--   ci_lower = clip(center - margin, 0, 1) ,  ci_upper = clip(center + margin, 0, 1)
-- Ref: https://en.wikipedia.org/wiki/Binomial_proportion_confidence_interval#Wilson_score_interval
--
-- The noise term dominates for low-volume rows (small n, few events), which is
-- exactly where the DP perturbation matters most. The one approximation is that
-- n (denom, un-noised) is treated as exact / public; the denominator's own
-- variance is not folded in.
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
    -- Propagated count-space DP noise variance of the numerator; folded into the
    -- Wilson margin below. COALESCE guards a NULL from an un-noised passthrough.
    COALESCE(noise_var, 0) as noise_var,
    -- DP noise lands on the numerator only, so for a low-volume signal/geo the
    -- noised numerator can swing the proportion outside [0, 1] (even negative) --
    -- clip to the valid range before publishing. This is the final post-process
    -- step, after all geo-aggregation, so it can't bias upstream sums; it only
    -- affects what's actually reported.
    LEAST(GREATEST({{ params.value_col }} / {{ params.reference_col }}, 0), 1) as clipped_pct
    FROM {{ params.source }}.{{ params.from_table_name }}
    WHERE {{ params.reference_col }} > 0
),
tbl_w_wilson AS (
    SELECT
    *,
    -- Wilson score interval, z = 1.645 (90%), noise folded in; see header.
    (clipped_pct + POWER(1.645, 2) / (2.0 * {{ params.reference_col }}))
        / (1.0 + POWER(1.645, 2) / {{ params.reference_col }}) as center,
    -- clipped_pct is already in [0, 1], so clipped_pct*(1-clipped_pct) can't be
    -- negative here; kept as GREATEST(..., 0) defensively in case of float
    -- rounding at the 0/1 boundary.
    1.645 * SQRT(
        GREATEST(clipped_pct * (1 - clipped_pct), 0) / {{ params.reference_col }}
        + POWER(1.645, 2) / (4.0 * POWER({{ params.reference_col }}, 2))
        -- c = noise_var / n^2 (propagated count-space variance -> proportion space).
        + (noise_var / POWER({{ params.reference_col }}, 2))
          * (1.0 + POWER(1.645, 2) / {{ params.reference_col }})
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
    -- Plain Wilson bounds are mathematically within [0, 1], but the noise term
    -- widens the margin past the score-equation roots, so center +/- margin can
    -- leave the valid range -- clip before scaling to a percentage.
    GREATEST(center - margin, 0) * 100.0 as ci_lower,
    LEAST(center + margin, 1) * 100.0 as ci_upper
FROM tbl_w_wilson;
