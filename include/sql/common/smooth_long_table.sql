-- Trailing-window smoother (AVG or SUM) for LONG-shaped tables. For each
-- series it unions the real rows with the gap dates a trailing window could
-- actually reach (a "pruned scaffold" -- see docs/SMOOTHING.md for a worked
-- example), computes the window aggregate in one pass, and trims the leading
-- partial windows.
--
-- Input: one row per (time_value, <partition_cols>) with one or more numeric
-- value columns. time_value may be date or timestamp. NULL and NaN both mean
-- "missing" throughout. Series with a NULL partition key are dropped entirely
-- -- fix the keys upstream.
--
-- With several value columns the scaffold is SHARED (a "real day" is one where
-- ANY column has data) while each column is gated on its own present count.
-- Worth it only when the columns' presence patterns coincide; see
-- docs/SMOOTHING.md.
--
-- Params:
--
--   partition_cols (required) -- the columns identifying a series
--       (e.g. geo_type, geo_value, measure).
--   value_cols (default [value_col]) -- the numeric columns to smooth,
--       each emitted under its own name. agg, null_fill, window_periods,
--       min_required and period_days are shared by all of them.
--   value_col (default 'value') -- single-column spelling of value_cols.
--   agg (default 'avg') -- 'avg' or 'sum'.
--   window_periods (default 7) -- window length, counted in periods, not
--       calendar days.
--   period_days (default 1) -- calendar-day spacing between periods. A weekly
--       source sets period_days=7; window_periods=3 is then a trailing
--       3-week window. Gap periods are generated stepping period_days from
--       each real row. All window/trim math scales by this and collapses to
--       plain daily behavior at the default.
--   min_required (default window_periods) -- minimum number of real
--       (non-NULL, non-NaN) days in the window needed to emit a value;
--       otherwise NULL. Lowering it bridges small interior holes instead of
--       blanking them.
--   null_fill (default 'null') -- what a missing day contributes to the
--       aggregate. Never affects the min_required gate, which always counts
--       real data.
--         'null' -- nothing; AVG divides by the number of present days.
--         'zero' -- a literal 0. Identical to 'null' for SUM; for AVG the
--             divisor becomes a fixed window_periods.
--         'avg' -- the window's own present-day average. Identical to 'null'
--             for AVG (algebraically collapses to the same expression); for
--             SUM this extrapolates a full-window total from a partial one
--             (present_avg * window_periods).
--   noise_var_col (default none) -- optional per-row noise variance carried
--       alongside the value column (e.g. propagated DP Laplace variance).
--       Propagated to MATCH how agg/null_fill combine the value (independent
--       draws, so the variance of a linear combination follows the
--       coefficients), over the m present days in the window:
--         AVG                    value = SUM(x)/m             -> var = SUM(var)/m^2
--         SUM (null / zero fill) value = SUM(x)               -> var = SUM(var)
--         SUM (avg fill)         value = AVG(x)*window_periods -> var = (window_periods/m)^2 * SUM(var)
--       Gated on the same min_required so it is only emitted where a value is.
--       Only supported with a SINGLE value column.
--   source, from_table_name, to_table_name -- input and output tables,
--       qualified as source.name.
--   index_cols (optional) -- if set, index the output on these columns and
--       ANALYZE.
--
-- Output: DROPs and recreates to_table with one smoothed row per
-- (time_value, <partition_cols>). Each series' rows are bounded by its own
-- data:
--
--   - They START one full window after the series' first real day, so leading
--     partial windows are never emitted.
--   - They END at the series' last real day, so a lagging series is never
--     padded past its data. There is no full-window cutoff on the right —
--     min_required alone governs how much of the trailing window may be
--     missing, so the most recent days can revise as lagged data arrives.
--     That churn is the accepted tradeoff for not withholding a lagging
--     series' recent values.
--   - Between those edges, a row is emitted for every real day and for every
--     gap day within window reach of one (strictly less than window_periods
--     periods after a real day). Gap days deeper into a reporting desert are
--     NOT emitted: their windows contain no data, so they could only ever be
--     the all-NULL placeholder rows this macro previously materialized (at
--     one point 72% of nickel's output, at ~9x the runtime).
--   - A series whose real range is shorter than one full window is withheld
--     entirely.

{%- set value_cols = params.value_cols | default([params.value_col | default('value')]) -%}
{%- set noise_var_col = params.noise_var_col | default(none) -%}
{%- set agg = (params.agg | default('avg')) | upper -%}
{%- set null_fill = (params.null_fill | default('null')) | lower -%}
{%- set pcols = params.partition_cols -%}
{%- set window_periods = (params.window_periods | default(7)) -%}
{%- set min_required = (params.min_required | default(window_periods)) -%}
{%- set period_days = (params.period_days | default(1)) -%}
{%- set window_span_days = (window_periods - 1) * period_days -%}
{#- Columns carried through the scaffold as-is; the gap rows NULL all of them. -#}
{%- set carried_cols = value_cols + ([noise_var_col] if noise_var_col else []) -%}
{%- set from_table = params.source ~ '.' ~ params.from_table_name -%}
{%- set to_table = params.source ~ '.' ~ params.to_table_name -%}

{#- Every fill mode must be written frame-size-independent (built from
    SUM/COUNT/AVG, which ignore NULLs): the pruned scaffold does not guarantee
    a full window_periods rows in every frame, so anything that divides by the
    frame's row count (e.g. AVG over COALESCEd values) would be wrong near
    pruned gaps. -#}
{%- macro agg_expr(col) -%}
{%- if null_fill == 'zero' and agg == 'AVG' -%}
SUM({{ col }}) OVER w / {{ window_periods }}::double precision
{%- elif null_fill == 'zero' -%}
SUM({{ col }}) OVER w
{%- elif null_fill == 'avg' and agg == 'SUM' -%}
AVG({{ col }}) OVER w * {{ window_periods }}
{%- else -%}
{{ agg }}({{ col }}) OVER w
{%- endif -%}
{%- endmacro %}

{#- Noise-variance propagation must MATCH how agg_expr combines the values (see
    the noise_var_col docstring above). agg_noise_var below is always SUM(var)
    over present days; here we scale it to the variance of the actual agg_expr.
    Single-value-column only, so present_count_<col> is unambiguous. -#}
{%- set pc0 = "s.present_count_" ~ value_cols[0] -%}
{%- if agg == 'AVG' -%}
{%- set noise_var_final_expr = "s.agg_noise_var / POWER(" ~ pc0 ~ ", 2)" -%}
{%- elif agg == 'SUM' and null_fill == 'avg' -%}
{%- set noise_var_final_expr = "POWER(" ~ window_periods ~ ", 2) * s.agg_noise_var / POWER(" ~ pc0 ~ ", 2)" -%}
{%- else -%}
{%- set noise_var_final_expr = "s.agg_noise_var" -%}
{%- endif %}

{%- if noise_var_col and value_cols | length > 1 %}
-- noise_var propagation divides by a single column's present count, so it has
-- no meaning across a shared multi-column scaffold. Fail loudly at run time.
DO $$ BEGIN RAISE EXCEPTION 'smooth_long_table: noise_var_col requires a single value column'; END $$;
{%- endif %}

DROP TABLE IF EXISTS {{ to_table }};

CREATE TABLE {{ to_table }} AS
-- Each series' own first and last real day -- a day where ANY value column is
-- non-NULL and non-NaN. The ::date cast lets the edge trim below use
-- `date + integer` arithmetic (invalid on timestamp); the ::double precision
-- cast makes the NaN check legal for integer value columns (NaN only exists in
-- the float/numeric domain) and is a no-op for float/numeric ones. Same cast
-- pattern in `with_next` below.
WITH bounds AS (
    SELECT
        {{ pcols | join(', ') }},
        MIN(time_value)::date AS min_time,
        MAX(time_value)::date AS max_time
    FROM {{ from_table }}
    WHERE ({% for c in value_cols %}({{ c }} IS NOT NULL AND {{ c }}::double precision != 'NaN'){{ " OR " if not loop.last }}{% endfor %})
      AND {% for c in pcols %}{{ c }} IS NOT NULL{{ " AND " if not loop.last }}{% endfor %}
    GROUP BY {{ pcols | join(', ') }}
),
-- Real rows, NaN normalized to NULL, each carrying its successor's date --
-- next_time bounds the gap generation below.
with_next AS (
    SELECT
        {{ pcols | join(', ') }},
        time_value::date AS time_value,
        LEAD(time_value::date) OVER (
            PARTITION BY {{ pcols | join(', ') }}
            ORDER BY time_value
        ) AS next_time
        {%- for c in value_cols %},
        CASE WHEN {{ c }}::double precision = 'NaN' THEN NULL ELSE {{ c }} END AS {{ c }}
        {%- endfor %}
        {%- if noise_var_col %},
        {{ noise_var_col }}
        {%- endif %}
    FROM {{ from_table }}
    WHERE {% for c in pcols %}{{ c }} IS NOT NULL{{ " AND " if not loop.last }}{% endfor %}
),
-- The pruned scaffold: real rows plus only the window-REACHABLE gap dates.
-- Each real row owns the gap strictly between itself and its successor,
-- capped at window reach; those open intervals partition the gaps, so no
-- date is ever generated twice and no dedup or anti-join is needed.
filled AS (
    SELECT {{ pcols | join(', ') }}, time_value{% for c in carried_cols %}, {{ c }}{% endfor %}
    FROM with_next
    UNION ALL
    SELECT
        w.{{ pcols | join(', w.') }},
        gs::date AS time_value,
        -- CASE WHEN FALSE gives a NULL of the column's own type; a bare or
        -- wider-cast NULL would widen the UNION column and change the
        -- aggregate's float arithmetic.
{% for c in carried_cols %}        CASE WHEN FALSE THEN w.{{ c }} END AS {{ c }}{{ "," if not loop.last }}
{% endfor %}    FROM with_next w
    CROSS JOIN LATERAL generate_series(
        w.time_value + {{ period_days }},
        LEAST(w.next_time - 1, w.time_value + {{ window_span_days }}),
        '{{ period_days }} days'
    ) AS gs
    -- Both conditions only skip provably-empty generate_series calls. The
    -- IS NOT NULL one matters for waste, not correctness: LEAST ignores NULL
    -- args, so the last row of a series would otherwise generate dates past
    -- its end (the max_time trim below would still drop them).
    WHERE w.next_time IS NOT NULL
      AND w.next_time > w.time_value + {{ period_days }}
),
-- Calculate the N-period windowed aggregation per series, requiring at least
-- `min_required` days be available in the window to report the aggregated
-- value. One window spec is shared by every value column; each column gets its
-- own present count (COUNT ignores NULLs) so the gate below is per-column.
smoothed AS (
    SELECT
        time_value{% for c in pcols %},
        {{ c }}{% endfor %}
        {%- for c in value_cols %},
        COUNT({{ c }}) OVER w AS present_count_{{ c }},
        {{ agg_expr(c) }} AS agg_value_{{ c }}
        {%- endfor %}
        {%- if noise_var_col %},
        -- SUM of per-day variances over the present days (SUM ignores NULLs, so
        -- gap days contribute nothing); scaled to the agg's variance below.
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
    s.{{ c }}{% endfor %}
    {%- for c in value_cols %},
    CASE
        WHEN s.present_count_{{ c }} >= {{ min_required }} THEN s.agg_value_{{ c }}
        ELSE NULL
    END AS {{ c }}
    {%- endfor %}
    {%- if noise_var_col %},
    -- Propagated noise variance, scaled to match `agg` (see noise_var_final_expr).
    -- Gated on the same present_count/min_required as the value it accompanies.
    CASE
        WHEN s.present_count_{{ value_cols[0] }} >= {{ min_required }}
            THEN {{ noise_var_final_expr }}
        ELSE NULL
    END AS {{ noise_var_col }}
    {%- endif %}
FROM smoothed s
JOIN bounds b USING ({{ pcols | join(', ') }})
-- Trim the leading partial windows (the first valid day is the earliest one
-- whose full window fits inside the series' real range) and everything past
-- the last real value -- rows can exist there because NULL/NaN source rows
-- and over-generated gap dates flow through `filled`.
WHERE s.time_value >= b.min_time + {{ window_span_days }}
  AND s.time_value <= b.max_time
;

{% if params.index_cols is defined and params.index_cols -%}
CREATE INDEX ON {{ to_table }} ({{ params.index_cols | join(', ') }});
ANALYZE {{ to_table }};
{%- endif %}
