# Sleepcycle

High-level differential privacy goals and design are in
[the spec doc](../INDICATOR_ANALYSIS_SUMMARY.md), which also holds more current
notes on the data source and its contents.

## Notes

### BigQuery source schema: `sleeplabels.cmu_delphi.county_daily`

Introspected 2026-06-08 via the `_inspect_bq.py` `dag.test()` utility. Use
`INFORMATION_SCHEMA.COLUMNS`, which is authoritative. A `get_table().schema`
read can be incomplete and silently drop columns.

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
| `pct_cough_10_plus` | FLOAT | NULLABLE | **percentage [0, 100]**; active DP measure |

Measure value ranges (from `_inspect_bq.py` `measure_ranges`):
- `pct_cough_2_plus`: min 0.0, mean 9.86, max 100.0, quartiles `[0, 0, 4.55, 11.76, 100]`, 0 nulls. A [0,100] percent.
- `avg_cough`: min 0.0, mean 0.79, max 338.57, quartiles `[0, 0.27, 0.56, 0.89, 338.57]`, 10,764 nulls. An unbounded average.

Notes:
- Sibling tables in the dataset: `delphi_cmu_county_daily` (historical; same
  measures but **no** `total_coughs`/`total_session_hours`) and `us_counties`
  (geo crosswalk: `county_geoid`, `county_name`, `state_fips_code`,
  `county_fips_code`, `geom GEOGRAPHY`).
- All this information can be obtained via the dev-only DAG `_inspect_bq.py`
  which hooks into Airflow's Connections.

### Adaptive snapshot schema

Some of our earlier S3 snapshots are missing the column `pct_cough_10_plus`
(and `total_coughs` / `total_session_hours`), since they were added later.
Rather than refuse those snapshots, `normalize` reads the loaded snapshot's
actual columns and pivots only the measures that are present.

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
              (denominator passes through; see docs/DIFFERENTIAL_PRIVACY.md)
geomap        county -> every geo in CONST.GEOS by SUMMING counts over the
              crosswalk (run_geomap rate_like=False -> map_count_like.sql)
smooth        7-day windowed mean of the counts (common/smooth_long_table.sql)
post-process  clip(100 * numerator / denominator, 0, 100)
              (postprocess_to_percent.sql), emits the _7dav signals
versioning    standard append-only versioning of the percent long table
```

**Why count space.** Counts are additive, so geo-aggregation and smoothing are
exact linear sums. Three payoffs:

- **The noise lands on the numerator**, the quantity with L1 sensitivity Δ, so
  the DP scale is `Δ/ε`, independent of the denominator. The shrink-with-`n`
  effect re-emerges only at the final divide.
- **Geo-agg goes first.** In exact arithmetic geo-agg and smoothing would
  commute (`Σ_county Σ_day = Σ_day Σ_county`), but `min_required` censoring
  breaks that: smoothing first would drop counties with too few present days
  before their partial counts could feed the aggregate. Aggregating first keeps
  those counts in the sums, and censoring applies once, per aggregated series.
  `SUM(num)/SUM(denom)` over counties is exactly the `user_count`-weighted rate
  at the target geo, with no rate weighting needed in geomap.
- **Clip is the only non-linear step**, so it runs **last** (in post-process),
  where it can't bias an upstream aggregate. Counts stay un-clipped (even
  negative) through every sum.

**Denominator as a measure row (decision).** The denominator (`user_count`)
travels as its **own measure row** in the long table, not as an extra column. So
geomap and smoothing treat it like any other additive count and stay
measure-agnostic. There are no two-column SQL variants, and it rides through the
DP step untouched by being listed in `passthrough_measures` rather than in a
`DP_CONFIGS` epsilon entry. The one cost is the final num/denom **join** in
post-process (`MEASURE_DENOMINATORS` maps each numerator to its denominator). We
chose this over a denominator *column* to avoid changing the shared
`map_count_like.sql` and smoothing SQL; revisit if a measure ever needs a
denominator a sibling doesn't share. Constants:
`DENOMINATOR_MEASURE`, `MEASURE_DENOMINATORS` in `utils/constants.py`.

> The 7-day smoothing window is post-processing and spends no DP budget.

### Differential Privacy

The DP design (mechanism, re-noise knobs, checklist for new pipelines) lives in
the repo-wide [`docs/DIFFERENTIAL_PRIVACY.md`](../../../docs/DIFFERENTIAL_PRIVACY.md);
high-level goals and decisions in [the spec doc](../INDICATOR_ANALYSIS_SUMMARY.md).
The DP step runs in-database as parameterized pgcrypto SQL built by
`dags/common/pipeline/utils/dp_noise.py`, frozen by golden vectors in
`tests/common/test_dp_noise.py` (see docs/DIFFERENTIAL_PRIVACY.md appendix F);
a runnable Python implementation of the same mechanism lives in the prototype
notebook `short_simulations.py` in this directory. What follows is sleepcycle's
own budget ledger.

**Budget ledger.** Sleepcycle's two released measures are nested (a ≥10-cough
user shifts both `pct_cough_2_plus` and `pct_cough_10_plus` counts), so the
per-user-day spend is the SUM of the configured epsilons. `DP_CONFIGS` splits
`ε_total = 1` uniformly over the two measures (`Fraction(1, 2)` each), with no
w-event window, so each person-day spends `ε_total`; a user present `D` days
spends `D · ε_total`.

### Geo keep-list

`CENSORED_GEOS` (county, msa, hrr, state) are computed for internal QA but
only specific allowed locations are published: `utils/geo_keep_list.csv`
(`KEEP_GEOS_LIST_PATH` in constants). The list was produced by
[`generate_geo_keep_list.Rmd`](generate_geo_keep_list.Rmd) from the geocorr
export, applying the by-eye + sample-size-vs-autocorrelation procedure recorded
in the spec doc §Privacy and censoring. To regenerate: rerun the Rmd and
overwrite `utils/geo_keep_list.csv`.

### Notebooks

There is an R notebook `short_simulations.Rmd` in this directory, which contains
some of Nat's experiments and demos for the differential privacy mechanism.
There is a port of that to a Python [Marimo notebook](https://marimo.io)
`short_simulations.py`. `sleepcycle_dp_compare.py` is a second marimo notebook
for comparing noised against un-noised pipeline output.

```sh
uv pip install marimo
uv run marimo edit dags/delphi_sleepcycle/docs/short_simulations.py --sandbox
```
