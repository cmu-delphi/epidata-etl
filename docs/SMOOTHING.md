### Moving-average / smoothing SQL macro

All smoothing goes through one macro, `include/sql/common/smooth_long_table.sql`:
a trailing time-window aggregate (AVG or SUM) per series over a LONG-shaped
table: one row per `time_value` × `partition_cols`, and one or more value
columns. Wide sources melt to long first (`melt_wide_table.sql`) when the long
shape buys something: a measure-grouped geomap, or measures with genuinely
different reporting patterns. They pivot back wide (`pivot_long_table.sql`)
where downstream math needs row-aligned columns. Where the measures are always
reported together, the pivot can come *before* the smoother instead, and one
call smooths every column at once (see `value_cols` below).

**Key properties.**

- *Arbitrary series keys.* `partition_cols` identifies a series, so one call
  smooths every series regardless of how many signal/geo dimensions there are.
- *Per-series gap-fill.* Missing dates are filled per series, bounded by that
  series' own first and last real day, not by a global date range, so a
  series that starts late or lags behind is never padded with days it has no
  data for.
- *Trimmed left edge.* Output starts one full window after each series' first
  real day, so leading partial windows are never emitted.
- *Predictable right edge.* Each series ends at its own last real day,
  independently of every other series, never padded beyond it.
- *Non-daily cadences.* `period_days` (default 1) sets the spacing between
  periods; `window_periods` counts periods, not calendar days. nrevss, a
  weekly source, sets `period_days=7`.
- *No DP awareness.* A noise variance is just another measure. Sleepcycle's DP
  step emits `<measure>_noise_var` rows riding the same (time, geo) keys as
  their numerator, so geomap sums them (variances add) and the smoother SUMs
  them like any other series. That is valid exactly as long as only linear ops
  touch the variance measure before its consumer. Under SUM the result is
  already the variance of the smoothed sum; an AVG-smoothing consumer would
  have to divide `SUM(var)/m` by `m` again (see `emit_present_count`).
- *`emit_present_count`.* Optional; also emits each value column's
  `present_count_<col>`: the raw window day count `m`, ungated. Its purpose
  is handing that `m` to a downstream variance correction like the AVG case
  above or to a downstream `n_effective` calculation (`sum(n_daily) / m`).
  Only sleepcycle uses `m` for the `n_effective` calculation. Never versioned.
- *Multiple value columns.* `value_cols` smooths several columns of a wide
  table in one call. `agg`, `null_fill`, `window_periods`, `min_required` and
  `period_days` are shared.

**Shared scaffold (`value_cols`).** With several value columns the scaffold is
built once for the whole row: a "real day" is one where *any* value column has
data, and the series' bounds are the min/max of those days. Only the gate stays
per-column: each column is compared against its own present count, so a
sparser column goes NULL rather than borrowing a neighbor's presence. That
makes the wide path a strict win only when the columns' presence patterns
coincide; otherwise the shared bounds extend a sparse column's emitted range
with rows that can only ever be NULL. Claims qualifies because missingness
there is purely row-level: `normalize_claims` fails the run outright if any
row has some of the five counts and not others, so five identical scaffolds
were being built where one would do.

**How gap-fill works: the pruned scaffold.** Window functions only emit on
rows that exist, so reporting a smoothed value on a date the source skipped
requires materializing a row for it. The naive approach (gap-fill every date
in each series' range and join the source back on) wastes most of its work:
a gap date more than a window past the last real row provably has no data in
its window, so it can only ever produce an all-NULL row. On nickel prod
data those unreachable dates were 72% of the output and ~9x the runtime
(885s → 98s), while every date that could carry a value is within
`window_periods` of a real row by definition.

So instead, each real row generates exactly the gap dates it can reach: `LEAD`
finds the next real date in the series, and the row emits NULL-value rows for
the open interval between them, capped at window reach. Take one series with
real rows on days **1, 2, 5, 12** and a 7-day window (reach = 6 days):

| real day | next day | generates gap days |
|---|---|---|
| 1 | 2 | `2..min(1, 7)`, empty (consecutive days, no gap) |
| 2 | 5 | `3..min(4, 8)` → **3, 4** |
| 5 | 12 | `6..min(11, 11)` → **6–11** |
| 12 | n/a | none (last row; nothing is emitted past a series' end) |

Union with the real rows: {1, 2, 5, 12} ∪ {3, 4, 6–11}, which is days 1–12,
each exactly once. No dedup is needed because the open intervals between
consecutive real rows *partition* the gap dates (every gap date has exactly
one immediate predecessor), and the reach cap only ever shrinks an interval.
With a longer second gap, say real rows 5 then 20, days 12–19 would be
pruned: day 11 is the last whose window `[5, 11]` still touches day 5.

One consequence of pruning: the emitted row set is real days plus *reachable*
gap days only; dates deeper in a reporting desert are absent rather than
all-NULL placeholder rows (downstream deletes NULL rows anyway). This also
means every fill mode inside the macro must be frame-size-independent (built
from SUM/COUNT, which ignore NULLs). A frame near a pruned gap holds fewer
than `window_periods` rows, so anything dividing by the frame's row count
would be wrong there.

**Who uses it.**

- **claims** melts its five wide claim-count columns only so the derived geos
  can be crosswalked in one measure-grouped geomap pass, then pivots straight
  back wide and SUMs all five columns over one shared scaffold, partitioned by
  `(geo_type, geo_value)` with `min_required=5`. The censor/ratio SQL reads
  that wide table directly.
- **nickel** geomaps first (county, then every other geo), then melts
  `value`/`denom`/`noise_var` and SUMs them in one 7-day pass per
  `(signal, geo_type, geo_value, age_group, fill_method, measure)` series with
  `min_required=5`, then pivots back wide to pair each signal with its
  denominator.
- **nrevss** is natively long and weekly: a trailing 3-week AVG of detections
  per `(geo_value, pathogen)` with `period_days=7` and `min_required=1`,
  joined back onto the unsmoothed table as a `_3wav` column.
- **sleepcycle** is natively long: a 7-day SUM of the (DP-noised) counts per
  `(geo_type, geo_value, measure)` with `min_required=5`, smoothing numerator,
  denominator and `_noise_var` measures alike; the percent is computed afterward as the ratio of the two smoothed counts. CIs, however, use `n_effective` since daily obs can't be assumed
  to be independent.
