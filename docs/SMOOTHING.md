### Moving-average / smoothing SQL macro

All smoothing goes through one macro, `include/sql/common/smooth_long_table.sql`:
a trailing time-window aggregate (AVG or SUM) per series over a LONG-shaped
table — one row per `time_value` × `partition_cols`, one value column. Wide
sources melt to long first (`melt_wide_table.sql`), smooth in a single pass
with the measure name as a partition column, and pivot back wide only where
downstream math needs row-aligned columns (`pivot_long_table.sql`).

**Key properties.**

- *Arbitrary series keys.* `partition_cols` identifies a series, so one call
  smooths every series regardless of how many signal/geo dimensions there are.
- *Per-series gap-fill.* Missing dates are filled per series, bounded by that
  series' own first and last real day — not by a global date range — so a
  series that starts late or lags behind is never padded with days it has no
  data for.
- *Trimmed left edge.* Output starts one full window after each series' first
  real day, so leading partial windows are never emitted.
- *Predictable right edge.* Each series ends at its own last real day —
  independently of every other series — never padded beyond it.
- *Non-daily cadences.* `period_days` (default 1) sets the spacing between
  periods; `window_periods` counts periods, not calendar days. nrevss, a
  weekly source, sets `period_days=7`.
- *Noise-variance propagation.* An optional `noise_var_col` is smoothed
  alongside the value as the variance of a mean over the m present days,
  `SUM(var_i)/m^2`, gated on the same `min_required`.

**How gap-fill works: the pruned scaffold.** Window functions only emit on
rows that exist, so reporting a smoothed value on a date the source skipped
requires materializing a row for it. The naive approach — gap-fill every date
in each series' range and join the source back on — wastes most of its work:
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
| 1 | 2 | `2..min(1, 7)` — empty (consecutive days, no gap) |
| 2 | 5 | `3..min(4, 8)` → **3, 4** |
| 5 | 12 | `6..min(11, 11)` → **6–11** |
| 12 | — | none (last row; nothing is emitted past a series' end) |

Union with the real rows: {1, 2, 5, 12} ∪ {3, 4, 6–11} — days 1–12, each
exactly once. No dedup is needed because the open intervals between
consecutive real rows *partition* the gap dates (every gap date has exactly
one immediate predecessor), and the reach cap only ever shrinks an interval.
Had the second gap been longer — real rows 5 then 20 — days 12–19 would be
pruned: day 11 is the last whose window `[5, 11]` still touches day 5.

One consequence of pruning: the emitted row set is real days plus *reachable*
gap days only; dates deeper in a reporting desert are absent rather than
all-NULL placeholder rows (downstream deletes NULL rows anyway). This also
means every fill mode inside the macro must be frame-size-independent (built
from SUM/COUNT, which ignore NULLs) — a frame near a pruned gap holds fewer
than `window_periods` rows, so anything dividing by the frame's row count
would be wrong there.

**Who uses it.**

- **claims** melts its five wide claim-count columns and SUMs them in one
  7-day pass partitioned by `(geo_type, geo_value, measure)` with
  `min_required=5`, then pivots back wide so the censor/ratio SQL can read
  numerators and the denominator row-aligned.
- **nickel** melts its signal × encountertype columns and SUMs them in one
  7-day pass per `(state, zip, age_group, measure)` series with
  `min_required=5`; the smoothed long table feeds the measure-grouped county
  geomap directly, and the pivot happens post-geomap to pair each signal with
  its denominator.
- **nrevss** is natively long and weekly: a trailing 3-week AVG of detections
  per `(geo_value, pathogen)` with `period_days=7` and `min_required=1`,
  joined back onto the unsmoothed table as a `_3wav` column.
- **sleepcycle** is natively long: a 7-day AVG of the (DP-noised) counts per
  `(geo_type, geo_value, measure)` with `min_required=5`, smoothing numerator
  and denominator measures alike and propagating `noise_var` alongside; the
  percent is computed afterward as the ratio of the two smoothed counts.
