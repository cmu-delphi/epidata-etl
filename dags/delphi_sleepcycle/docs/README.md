# Sleepcycle

## TODO

Dmitry's TODOs to track partial implementation.

- [x] We need to add 7day smoothing signals as well. This is in addition to the
  regular non-smoothed signals. Smoothing uses the unified
  `include/sql/common/smooth_long_table.sql` macro (long-shaped: one row per
  time_value x partition_cols). It gap-fills to contiguous dates, bridges small
  interior gaps via `min_required`, and truncates each series at the latest
  fully-present 7-day window so the right edge doesn't churn as recent days
  backfill. (Superseded the earlier bespoke `smooth_counts.sql`, which had a
  dynamic right-boundary window that shifted version-to-version.)

- [ ] Aggregation to levels other than state?

## Notes

### BigQuery source schema: `sleeplabels.cmu_delphi.county_daily`

Introspected 2026-06-08 via the `_inspect_bq.py` `dag.test()` utility
(`INFORMATION_SCHEMA.COLUMNS`, authoritative — an earlier `get_table().schema`
read was incomplete and dropped `pct_cough_2_plus`).

- **Rows:** 3,043,224 · **Size:** 0.21 GB
- **Partitioning:** `TimePartitioning(field='date', type_='DAY')`
- **Clustering:** `['county_geoid']`
- **Date span:** 2023-01-01 → 2026-06-08 (1,234 days, ~2,466 rows/day)

| column | type | mode | notes |
|---|---|---|---|
| `date` | DATE | REQUIRED | partition key |
| `county_geoid` | STRING | REQUIRED | clustering key; 5-digit FIPS |
| `county_name` | STRING | NULLABLE | |
| `user_count` | INTEGER | NULLABLE | DP denominator `n` |
| `total_coughs` | FLOAT | NULLABLE | raw numerator (sum) |
| `total_session_hours` | FLOAT | NULLABLE | raw numerator (sum) |
| `avg_cough` | FLOAT | NULLABLE | unbounded average, range [0, 338.6], 10,764 nulls |
| `avg_median_respiratory_rate` | FLOAT | NULLABLE | |
| `avg_median_respiratory_rate_deviation` | FLOAT | NULLABLE | |
| `pct_cough_2_plus` | FLOAT | NULLABLE | **percentage [0, 100]** (mean 9.86, median ~4.5), 0 nulls; active DP measure |

Measure value ranges (from `_inspect_bq.py` `measure_ranges`):
- `pct_cough_2_plus`: min 0.0, mean 9.86, max 100.0, quartiles `[0, 0, 4.55, 11.76, 100]`, 0 nulls — a [0,100] percent.
- `avg_cough`: min 0.0, mean 0.79, max 338.57, quartiles `[0, 0.27, 0.56, 0.89, 338.57]`, 10,764 nulls — an unbounded average.

Notes:
- Sibling tables in the dataset: `delphi_cmu_county_daily` (historical; same
  measures but **no** `total_coughs`/`total_session_hours`) and `us_counties`
  (geo crosswalk: `county_geoid`, `county_name`, `state_fips_code`,
  `county_fips_code`, `geom GEOGRAPHY`).
- All this information can be obtained via the dev-only DAG `_inspect_bq.py`
  which hooks into Airflow's Connections.

### Count-space pipeline

This pipeline is shaped differently from the other indicators: it stays in
**count space** (numerator counts + denominator counts) from `normalize` through
geo-aggregation and smoothing, and only divides back to a percent in the final
post-process. Stage flow:

```
normalize     raw county CSV -> long table of additive COUNTS
              (one numerator-count row per measure + one user_count
              denominator measure row)
DP noise      PRF-keyed Laplace noise on the county numerator COUNTS
              (denominator passes through; see DIFFERENTIAL_PRIVACY.md)
geomap        county -> state by SUMMING counts over the crosswalk
              (run_geomap rate_like=False -> map_count_like.sql)
smooth        7-day windowed mean of the counts (common/smooth_long_table.sql)
post-process  clip(100 * numerator / denominator, 0, 100)
              (postprocess_to_percent.sql), emits raw + _7dav signals
versioning    standard append-only versioning of the percent long table
```

**Why count space.** Counts are additive, so geo-aggregation and smoothing are
exact linear sums. Three payoffs:

- **The noise lands on the numerator** — the quantity with L1 sensitivity Δ — so
  the DP scale is `Δ/ε`, independent of the denominator. (The shrink-with-`n`
  effect re-emerges only when we finally divide.)
- **Geo-agg and smoothing commute.** `Σ_county Σ_day = Σ_day Σ_county` for both
  numerator and denominator, so "smooth before or after geo-agg" gives identical
  numbers; we pick the order for convenience. (The old proportion-weighted path
  did not commute this cleanly.) `SUM(num)/SUM(denom)` over counties is exactly
  the `user_count`-weighted state rate — for free, no rate weighting in geomap.
- **Clip is the only non-linear step**, so it runs **last** (in post-process),
  where it can't bias an upstream aggregate. Counts stay un-clipped (even
  negative) through every sum.

**Denominator as a measure row (decision).** The denominator (`user_count`)
travels as its **own measure row** in the long table, not as an extra column. So
geomap and smoothing treat it like any other additive count and stay
measure-agnostic — no two-column SQL variants, and it rides through the DP step
untouched simply by not being listed in `DP_NOISE_MEASURES`. The one cost is the
final num↔denom **join** in post-process (`MEASURE_DENOMINATORS` maps each
numerator to its denominator). We chose this over a denominator *column* to avoid
modifying the shared `map_count_like.sql` / smoothing SQL; revisit if a measure
ever needs a denominator a sibling doesn't share. Constants:
`DENOMINATOR_MEASURE`, `MEASURE_DENOMINATORS` in `utils/constants.py`.

> Privacy-unit vs smoothing window: the DP unit is the **person-day** (count
> sensitivity Δ=1), and is unrelated to the 7-day **smoothing** window, which is
> post-processing and spends no budget. Don't conflate them.

### Moving-average / smoothing SQL macros

Three trailing-window macros live in `include/sql/common/`. They all compute the
same idea — a trailing time-window aggregate per series over a date range — but
differ in table shape, aggregate, and correctness. **`smooth_long_table.sql` is
the intended standard going forward**; the other two predate it and are still
wired into other pipelines.

| macro | agg | table shape | gap-fill | right edge | used by |
|---|---|---|---|---|---|
| `smooth_long_table.sql` | AVG or SUM | **long**: `time_value` × `partition_cols`, one `value_col` | per-series date range, bounded by each series' own (min, max) real day | ends at the series' own last real day; `min_required` alone governs how much of the trailing window may be missing (no full-window cutoff) | sleepcycle |
| `calculate_moving_avg.sql` | AVG | **wide**: single `signal_col` (+ `extra_partition_cols`) | `geo_value` × dates only | none | nrevss |
| `calculate_parallel_seven_day_sum.sql` | SUM | **wide**: multiple `signal_cols` | `geo_value` × dates | none (first 6 days dropped on the *left*) | claims, nickel |

**How they differ.** The wide macros carry each signal as its own column and
identify a series by `geo_value` (plus, for `calculate_moving_avg`, optional
`extra_partition_cols`). `smooth_long_table` carries signals as *rows* (a
`measure`/signal value in the long table) and takes an arbitrary
`partition_cols` list, so one call smooths every series regardless of how many
signal/geo dimensions there are. It is also the only one that gap-fills per
series (not globally) and bounds both edges to that series' own real data
range, so a series that starts late or lags behind never gets padded with
days it has no data for.

**Known issues.**

- `calculate_moving_avg.sql`:
  1. **Won't render without `extra_partition_cols`** — the bare-column SELECT
     line emits a stray `,` and Postgres rejects it. It only runs in the
     partitioned mode.
  2. **Broken gap-fill in that mode.** The scaffold cross-joins only `geo_value`
     and the left join keys on `(geo_value, time_value)`, *not* the partition
     cols. A fully-absent `(geo, date)` comes back with NULL partition cols and
     orphans into a junk partition; multiple partition values at one
     `(geo, date)` fan out. So recent gaps surface as NULL/garbage rather than
     smoothed values.
  3. No right-edge handling.
- `calculate_parallel_seven_day_sum.sql`:
  1. Series key is `geo_value` only — no room for an extra series dimension
     (e.g. measure/pathogen) beyond the multiple value columns.
  2. Special `min_allowed_week_size == 0` path back-fills NULL value columns
     with 0 (a source-specific convention for "missing means true zero").
  3. **Right-edge churn.** Correct gap-fill + `min_allowed_week_size` + no
     truncation means recent partial windows are emitted and then *revised*
     version-to-version as lagged days arrive (nothing upstream changed — only
     the window filled in). This is the concrete example of the churn
     `smooth_long_table`'s truncation is designed to prevent.
- `smooth_long_table.sql`:
  1. A series whose real range never reaches a full window (max_time -
     min_time < window_days - 1) has no valid output day and is withheld
     entirely.
  2. The `min_allowed_week_size == 0` zero-fill convention is available via
     `null_fill='zero'` (missing days count as 0 rather than being excluded);
     wire it up when migrating claims/nickel.

**Migration status.** nrevss, claims, and nickel still use the wide macros.
The plan is to melt them to the long shape and move them onto
`smooth_long_table.sql` in follow-ups; the wide macros can be retired once the
last caller is gone.

### Differential Privacy

See differential privacy design notes in [`DIFFERENTIAL_PRIVACY.md`](DIFFERENTIAL_PRIVACY.md).
The DP step is implemented in Python (`dags/common/pipeline/utils/dp_noise.py`). A pgcrypto SQL twin
(with bit-parity tests) was prototyped and removed; search the commit log for
"sql twin" to recover it.

### Notebooks

There is an R notebook `short_simulations.Rmd` in this directory, which contains
some of Nat's experiments and demos for the differential privacy mechanism.
There is a port of that to a Python [Marimo notebook](https://marimo.io)
`short_simulations.py`.

```sh
uv pip install marimo
uv run marimo edit dags/delphi_sleepcycle/docs/short_simulations.py --sandbox
```
