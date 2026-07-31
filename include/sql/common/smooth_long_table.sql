-- Unified trailing-window smoother for LONG-shaped tables.
--
-- Input contract: one row per (time_value, <partition_cols>) with a numeric
-- `value_col`. `time_value` may be `date` or `timestamp` -- bounds cast it to
-- `date` (`date + integer` is valid in Postgres, `timestamp + integer` is
-- not, which the trim step below relies on). `partition_cols` are the
-- series-identifying columns (e.g. geo_type, geo_value, measure). Supersedes
-- the wide-shaped
-- calculate_moving_avg.sql / calculate_parallel_seven_day_sum.sql; migrate those
-- pipelines onto this by melting to long.
--
-- `window_periods` counts periods, not calendar days -- `period_days`
-- (default 1) is the calendar-day spacing between periods, so a weekly source
-- sets period_days=7 and window_periods=3 for a trailing 3-week window. The
-- scaffold steps by period_days, and the window/trim math below scales by it
-- (window_span_days = (window_periods - 1) * period_days), collapsing back to
-- today's daily-only behavior when period_days=1.
--
-- Three things it guarantees, in order:
--
--   1. PER-SERIES BOUNDED RANGE. `bounds` finds each series' own first and
--      last real (non-NULL, non-NaN) day, [min_time, max_time]. The scaffold
--      (gap-filled contiguous dates) only spans that range, not a global
--      min/max across every series -- so a series that starts late or lags
--      behind on recent days never gets padded with days outside of the range
--      it originally reported on.
--
--   2. TOLERANT INTERIOR. A day reports the window agg when at least
--      `min_required` days are present out of the N days of the full window
--      (COUNT ignores gap-filled and NaN-normalized NULLs); this bridges
--      small interior holes instead of blanking them.
--
--   3. TRIMMED EDGES, NO SEPARATE CUTOFF. The output only starts at
--      `min_time + window_span_days` -- the earliest day whose N-period window
--      could possibly be fully inside the series' real range -- so we never
--      emit the leading partial-window NULLs rule 2 would otherwise produce.
--      The output ends at `max_time`, the series' own last real day, so a
--      lagging series doesn't trail off into NULLs padded past its actual
--      data. There is no additional "last fully-present window" cutoff on the
--      right: min_required alone governs how much of the trailing window may
--      be missing, even at the last emitted day. That day can still churn as
--      later days backfill (unlike the old full-window cutoff), which is the
--      accepted tradeoff for not withholding a lagging series' recent data.
--
-- NULL and NaN are treated identically as "missing" throughout: NaN in
-- value_col is normalized to NULL before it reaches COUNT/agg, and the
-- per-series bounds only consider real (non-NULL, non-NaN) rows. The NaN
-- checks cast to double precision first -- comparing an integer column
-- directly to the string 'NaN' is a Postgres type error (NaN only exists in
-- the float/numeric domain), and the cast is a no-op for value_cols that are
-- already float/numeric.
--
-- A series whose real range never reaches a full window (max_time - min_time
-- < window_span_days) has no valid output day and is withheld entirely -- a
-- window average is never even partially inside its data there.
--
-- `null_fill` controls what a missing day within a window contributes to
-- agg_value (it never affects present_count or the min_required gate above --
-- that's always based on real data, regardless of fill mode):
--
--   'null' (default) -- missing days contribute nothing; SUM/AVG ignore them
--      (AVG divides by present_count, not window_periods).
--   'zero' -- missing days count as a literal 0. For SUM this is identical to
--      'null' (adding zeros doesn't change a sum). For AVG this changes the
--      divisor from present_count to a fixed window_periods.
--   'avg' -- missing days are filled with the window's own present-day
--      average. For AVG this is mathematically identical to 'null' (filling
--      with the mean and then averaging over window_periods algebraically
--      collapses back to sum_present / present_count), so it's implemented as
--      the same expression. For SUM this extrapolates a full-window total
--      from a partial one: present_avg * window_periods.
--
-- OPTIONAL `noise_var_col` (default none): a per-row count-space variance carried
-- alongside value_col (e.g. propagated DP Laplace noise variance). It is smoothed
-- as the variance of a MEAN over the present days, NOT the plain window agg:
--   smoothed_noise_var = SUM(noise_var over present days) / present_count^2
-- (variance of avg(X_i) = sum(var_i)/m^2 for independent draws). It gates on the
-- same present_count / min_required as value_col, so it is only emitted where a
-- smoothed value is emitted. Independent of `agg`/`null_fill` (those govern the
-- value; the noise variance always propagates as var-of-a-mean over present days).

{%- set value_col = params.value_col | default('value') -%}
{%- set noise_var_col = params.noise_var_col | default(none) -%}
{%- set agg = (params.agg | default('avg')) | upper -%}
{%- set null_fill = (params.null_fill | default('null')) | lower -%}
{%- set pcols = params.partition_cols -%}
{%- set window_periods = (params.window_periods | default(7)) -%}
{%- set min_required = (params.min_required | default(window_periods)) -%}
{%- set period_days = (params.period_days | default(1)) -%}
{%- set window_span_days = (window_periods - 1) * period_days -%}
{%- set from_table = params.source ~ '.' ~ params.from_table_name -%}
{%- set to_table = params.source ~ '.' ~ params.to_table_name -%}

{%- if null_fill == 'zero' -%}
{%- set agg_expr = agg ~ "(COALESCE(" ~ value_col ~ ", 0.0)) OVER w" -%}
{%- elif null_fill == 'avg' and agg == 'SUM' -%}
{%- set agg_expr = "AVG(" ~ value_col ~ ") OVER w * " ~ window_periods -%}
{%- else -%}
{%- set agg_expr = agg ~ "(" ~ value_col ~ ") OVER w" -%}
{%- endif %}

DROP TABLE IF EXISTS {{ to_table }};

CREATE TABLE {{ to_table }} AS
-- For each set of keys, generate a complete set of time_values bounded by the
-- earliest and latest time_values seen in the source table.
WITH bounds AS (
    SELECT
        {{ pcols | join(', ') }},
        MIN(time_value)::date AS min_time,
        MAX(time_value)::date AS max_time
    FROM {{ from_table }}
    WHERE {{ value_col }} IS NOT NULL
      AND {{ value_col }}::double precision != 'NaN'
    GROUP BY {{ pcols | join(', ') }}
),
scaffold AS (
    SELECT
        gs::date AS time_value{% for c in pcols %},
        b.{{ c }}{% endfor %}
    FROM bounds b
    CROSS JOIN LATERAL generate_series(b.min_time, b.max_time, '{{ period_days }} days') AS gs
),
-- Join the complete set of dates onto the source table. Since the windowed
-- aggregation calculation only reports values for dates that are already included
-- in the raw data, the source data must include a complete set of dates so
-- that we can report the moving average on missing dates, too.
filled AS (
    SELECT
        sc.time_value{% for c in pcols %},
        sc.{{ c }}{% endfor %},
        CASE WHEN t.{{ value_col }}::double precision = 'NaN' THEN NULL ELSE t.{{ value_col }} END AS {{ value_col }}
        {%- if noise_var_col %},
        t.{{ noise_var_col }} AS {{ noise_var_col }}
        {%- endif %}
    FROM scaffold sc
    LEFT JOIN {{ from_table }} t
        ON t.time_value = sc.time_value
        {%- for c in pcols %}
        AND t.{{ c }} = sc.{{ c }}
        {%- endfor %}
),
-- Calculate the N-period windowed aggregation per series, requiring at least
-- `min_required` days be available in the window to report the aggregated
-- value.
smoothed AS (
    SELECT
        time_value{% for c in pcols %},
        {{ c }}{% endfor %},
        -- Count ignores NULLs
        COUNT({{ value_col }}) OVER w AS present_count,
        {{ agg_expr }} AS agg_value
        {%- if noise_var_col %},
        -- Numerator of the var-of-a-mean: SUM over present days (SUM ignores NULLs,
        -- so gap-filled days contribute nothing); divided by present_count^2 below.
        SUM({{ noise_var_col }}) OVER w AS agg_noise_var
        {%- endif %}
    FROM filled
    WINDOW w AS (
        PARTITION BY {{ pcols | join(', ') }}
        ORDER BY time_value
        RANGE BETWEEN INTERVAL '{{ window_span_days }} days' PRECEDING AND CURRENT ROW
    )
)
SELECT
    s.time_value{% for c in pcols %},
    s.{{ c }}{% endfor %},
    CASE
        WHEN s.present_count >= {{ min_required }} THEN s.agg_value
        ELSE NULL
    END AS {{ value_col }}
    {%- if noise_var_col %},
    -- Variance of the mean over the m present days: sum(var_i)/m^2. Gated on the
    -- same present_count/min_required as the value it accompanies.
    CASE
        WHEN s.present_count >= {{ min_required }}
            THEN s.agg_noise_var / POWER(s.present_count, 2)
        ELSE NULL
    END AS {{ noise_var_col }}
    {%- endif %}
FROM smoothed s
JOIN bounds b USING ({{ pcols | join(', ') }})
-- Drop first N-1 dates because they are always computed on artificially
-- less-than-full windows.
WHERE s.time_value >= b.min_time + {{ window_span_days }}
;

{% if params.index_cols is defined and params.index_cols -%}
CREATE INDEX ON {{ to_table }} ({{ params.index_cols | join(', ') }});
ANALYZE {{ to_table }};
{%- endif %}
