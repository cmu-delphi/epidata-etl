-- Final post-process: divide the count signals back to a percent, clip, and
-- attach a Wilson score confidence interval (ci_lower, ci_upper).
--
-- This is the one place numerator and denominator counts are paired (joined per
-- (time, geo)) and the only non-linear step in the pipeline -- the clip to
-- [0,100] also enforces non-negativity. It is done last, after geo-aggregation
-- and smoothing, so it can't bias any upstream sum.
--
--   prop  = clip( numerator_count / denominator_count , 0, 1 )
--   value = 100 * prop
--
-- The interval is the Wilson score interval (z = 1.645, a 90% level), with the
-- DP Laplace noise variance folded into the score equation. Wilson is asymmetric
-- and well-behaved near 0/1 and for small n, so we store the two bounds directly
-- rather than a single symmetric SE.
--
-- Derivation: the score interval solves (prop - p)^2 = z^2 * Var(p) for p, where
-- the variance carries both the binomial sampling term and the noise term:
--   Var(p) = p(1-p)/n + c ,   c = noise_var / n^2
-- `noise_var` is the count-space variance of the numerator, PROPAGATED from the
-- DP step rather than recomputed here from a scale `b`. It travels as a PLAIN
-- MEASURE, `<num>_noise_var`, riding the same (time, geo) rows as its
-- numerator, so every linear step in between carries it with no DP-specific
-- plumbing:
--   dp_noise    emits the measure with value 2*b^2 per county draw
--   geomap      SUMs it grouped by measure -- independent draws, variances add
--   smoothing   SUMs it like any other measure over the window's present
--               days -- independent daily draws, so the summed variance IS
--               the variance of the smoothed (summed) numerator. Both paths
--               use the joined measure as-is. A windowed SUM ratio is only the
--               pooled rate if numerator and denominator share present days;
--               normalize_sleepcycle_table raises on any missing value to
--               guarantee that.
-- Dividing the count-space variance by n^2 converts it to proportion space, so
-- c = noise_var / n^2 is the noise term. Un-noised measures have no
-- `_noise_var` measure at all -- the LEFT JOIN coalesces to 0, leaving the
-- plain Wilson interval. Solving the quadratic in p gives, with n = denom_eff:
--   center = ( prop + z^2/(2n) ) / ( 1 + z^2/n )
--   margin = z * sqrt( prop*(1-prop)/n + z^2/(4n^2) + c*(1 + z^2/n) ) / (1 + z^2/n)
--   ci_lower = clip(center - margin, 0, 1) ,  ci_upper = clip(center + margin, 0, 1)
--
-- Ref: https://en.wikipedia.org/wiki/Binomial_proportion_confidence_interval#Wilson_score_interval
--
-- Because the variance is propagated (summed across geo-agg and smoothing),
-- the noise term is EXACT for both aggregated and smoothed
-- numerators. The `_noise_var` measures are internal to this chain and never
-- published: the INSERT below emits one explicit signal name per
-- measure_denominators entry.
--
-- This uses one approximation: n (denom_eff, the un-noised user_count) is treated as exact / public;
-- the denominator's own variance is not folded in.
--
-- When we smooth, we calculate n as the 7-day SUM of user_count.
-- Using n directly in our CI calculations would 
-- treat the collection of obs as n independent trials. Repeat users across days, however,
-- make the true effective n smaller, since values between days are highly correlated.
-- So using n directly would make the CIs somewhat too narrow. Instead, we calculate n_effective
-- as AVG(user_count) and use that in most places in the CI calculation.
-- However, we use SUM(user_count) for calculating variance from the pooled DP noise, since
-- it is truly independent. Using n_effective for the DP noise inflates the CIs.
-- See INDICATOR_ANALYSIS_SUMMARY.md "Uncertainty" for details.
--
-- The from_table holds every geo in CONST.GEOS, including very small locations in
-- CONST.CENSORED_GEOS (kept upstream for internal QA); this is the
-- publication boundary, so only CONST.UNCENSORED_GEOS + allowed locations
-- from the KEEP_GEOS_LIST are kept here.
--
-- params.signal_suffix distinguishes the raw signal ('') from the smoothed one
-- ('_7dav'). Rows with a NULL/<=0 denominator or a NULL numerator (e.g. a
-- smoothed value below the min-days threshold) are dropped, not emitted as NULL.


{# Smoothed invocations carry the smoother's per-row window size; the raw
   table has no such column and needs none (m = 1). #}
{% set m_expr = "n.present_count_value" if params.signal_suffix else "1.0" %}

INSERT INTO {{ params.source }}.{{ params.long_table_name }}
    (signal, geo_type, geo_value, fill_method, delphi_derived, time_value, value, ci_lower, ci_upper)
{% for num, denom in params.measure_denominators.items() %}
SELECT
    '{{ num }}{{ params.signal_suffix }}' AS signal,
    geo_type,
    geo_value,
    'source' AS fill_method,
    FALSE AS delphi_derived,  -- same rule as fill_method: <> 'source'
    time_value,
    100.0 * prop AS value,
    100.0 * GREATEST(center - margin, 0.0) AS ci_lower,
    100.0 * LEAST(center + margin, 1.0) AS ci_upper
FROM (
    SELECT
        geo_type,
        geo_value,
        time_value,
        prop,
        -- Wilson score interval, z = 1.645 (90%), noise folded in (see header).
        (prop + POWER(1.645, 2) / (2.0 * denom_eff))
            / (1.0 + POWER(1.645, 2) / denom_eff) AS center,
        1.645 * SQRT(
            -- GREATEST guards float rounding at the 0/1 boundary.
            GREATEST(prop * (1.0 - prop), 0) / denom_eff
            + POWER(1.645, 2) / (4.0 * POWER(denom_eff, 2))
            -- c = noise_var / n^2 (propagated count-space variance -> proportion space).
            + (noise_var / POWER(denom_total, 2))
              * (1.0 + POWER(1.645, 2) / denom_eff)
        ) / (1.0 + POWER(1.645, 2) / denom_eff) AS margin
    FROM (
        SELECT
            n.geo_type,
            n.geo_value,
            n.time_value,
            -- Equivalent to average daily sample size. Use this for most values of `n`
            -- in the CI formula, since we can't assume that daily values are independent.
            d.value / {{ m_expr }} AS denom_eff,
            -- Use sum of daily sample sizes for aggregated DP noise term only.
            d.value AS denom_total,
            -- Propagated numerator noise variance (SUMmed across geo-agg, SUMmed
            -- across smoothing), in count units.
            -- COALESCE covers an un-noised measure, which emits no variance row.
            COALESCE(nv.value, 0.0) AS noise_var,
            GREATEST(LEAST(n.value / d.value, 1.0), 0.0) AS prop
        FROM {{ params.source }}.{{ params.from_table_name }} n
        JOIN {{ params.source }}.{{ params.from_table_name }} d
            ON n.time_value = d.time_value
           AND n.geo_type  = d.geo_type
           AND n.geo_value = d.geo_value
        LEFT JOIN {{ params.source }}.{{ params.from_table_name }} nv
            ON nv.time_value = n.time_value
           AND nv.geo_type  = n.geo_type
           AND nv.geo_value = n.geo_value
           AND nv.measure   = '{{ num }}_noise_var'
        WHERE n.measure = '{{ num }}'
            AND d.measure = '{{ denom }}'
            AND n.value IS NOT NULL
            AND d.value > 0
            AND (
                n.geo_type IN {{ params.keep_geos }}
                {% if params.keep_specific_locations -%}
                -- Use IN-VALUES here so comparisons to keep list are hash lookups
                OR (n.geo_type, n.geo_value) IN (VALUES
                    {% for keep_geotype, keep_geoval in params.keep_specific_locations -%}
                    ('{{ keep_geotype }}', '{{ keep_geoval }}'){{ "," if not loop.last }}
                    {% endfor %}
                )
                {%- endif %}
            )
    ) calc
) wilson
{{ "UNION ALL" if not loop.last else "" }}
{% endfor %}
;
