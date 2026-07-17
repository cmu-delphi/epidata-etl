-- Final post-process: divide the count signals back to a percent, clip, and
-- attach a Wald standard error.
--
-- This is the one place numerator and denominator counts are paired (joined per
-- (time, geo)) and the only non-linear step in the pipeline -- the clip to
-- [0,100] also enforces non-negativity. It is done last, after geo-aggregation
-- and smoothing, so it can't bias any upstream sum.
--
--   prop   = clip( numerator_count / denominator_count , 0, 1 )
--   value  = 100 * prop
--   stderr = 100 * sqrt( prop*(1-prop)/(n+1) + 2*(b/n)^2 )
--
-- The stderr is Nat's Wald-with-noise formula (see docs/short_simulations.Rmd):
-- the first term is the sampling variance of the (noised, clipped) proportion;
-- the second is the variance of the Laplace noise expressed on the proportion
-- scale -- `b` (params.measure_noise_scales, = 1/ε as in dp_noise.py) is
-- the count-space spread, so b/n is the proportion-space spread and 2*(b/n)^2
-- its variance. b = 0 for un-noised measures, leaving the plain Wald stderr.
--
-- Known approximation: the noise term treats the aggregate as ONE Laplace draw.
-- A state numerator sums K independent county draws (true noise variance ~K x
-- larger) and a smoothed numerator averages over the window (variance / window);
-- accepted for now -- revisit if the by-eye noise review needs exact stderrs.
--
-- The from_table holds every geo CONST.GEOS computes, including
-- CONST.CENSORED_GEOS (kept upstream for internal QA); this is the
-- publication boundary, so params.censored_geos is filtered out here.
-- params.signal_suffix distinguishes the raw signal ('') from the smoothed one
-- ('_7dav'). Rows with a NULL/<=0 denominator or a NULL numerator (e.g. a
-- smoothed value below the min-days threshold) are dropped, not emitted as NULL.

INSERT INTO {{ params.source }}.{{ params.long_table_name }}
    (signal, geo_type, geo_value, fill_method, time_value, value, stderr)
{% for num, denom in params.measure_denominators.items() %}
SELECT
    '{{ num }}{{ params.signal_suffix }}' AS signal,
    geo_type,
    geo_value,
    'source' AS fill_method,
    time_value,
    100.0 * prop AS value,
    -- TODO: Change this to Wilson.
    100.0 * SQRT(
        prop * (1.0 - prop) / (denom_count + 1.0)
        + 2.0 * POWER({{ params.measure_noise_scales[num] }}::double precision / denom_count, 2)
    ) AS stderr
FROM (
    SELECT
        n.geo_type,
        n.geo_value,
        n.time_value,
        d.value AS denom_count,
        GREATEST(LEAST(n.value / d.value, 1.0), 0.0) AS prop
    FROM {{ params.source }}.{{ params.from_table_name }} n
    JOIN {{ params.source }}.{{ params.from_table_name }} d
        ON n.time_value = d.time_value
       AND n.geo_type  = d.geo_type
       AND n.geo_value = d.geo_value
    WHERE n.measure = '{{ num }}'
      AND d.measure = '{{ denom }}'
      AND n.value IS NOT NULL
      AND d.value > 0
      AND n.geo_type NOT IN {{ params.censored_geos }}
) calc
{{ "UNION ALL" if not loop.last else "" }}
{% endfor %}
;
