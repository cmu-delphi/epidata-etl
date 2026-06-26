# Sleepcycle

## Nat's TODO

Nat's original task list in Slack.

- [x] We're only processing pct_cough_2_plus field. Want to report noised percent + noised standard error, daily and 7-day avg
  - [x] Apply differential privacy to positive counts (numerator) at county level only.
  - [x] Laplacian noise with location = 0, scale = delta/epsilon, epsilon = 4, delta = 1
    - Verified 2026-06-09: `DP_NOISE_MEASURES["pct_cough_2_plus"]["epsilon_ref"] = 4.0`
      overrides the `epsilon_ref=1.0` function defaults in `dp_noise.py` /
      `dp_noise_sql.py` (which are only fallbacks). With `days_in_window=1`,
      `n_geos=1`, person-level: ε=4, Δ=1, scale `b = 1/4`.
  - [x] Important: let noised values be outside [0, n]
    - Verified 2026-06-09: no clipping at the county/DP step (only the quantile
      `u` is clipped away from 0/1 to keep tails finite). Noised counts stay
      unclipped — even negative — through geomap and smoothing; the [0,100]
      clip happens once, in `postprocess_to_percent.sql`.
- [x] Then aggregate noised county data to higher geo levels
  - [x] For aggregation, sum counts (don't average percentages)
  - [x] Then re-calculate percentages
  - [x] Then threshold resulting values to [0, 100]
  - [x] Then calculate standard errors
    - Done in `postprocess_to_percent.sql` via Nat's Wald-with-noise formula:
      `stderr = 100 * sqrt(prop*(1-prop)/(n+1) + 2*(b/n)^2)` where `b = Δ/ε` is
      the count-space noise scale (shared with the DP step via
      `count_noise_scale`) and `n` is the aggregated denominator. Known
      approximation: treats the aggregated numerator as ONE Laplace draw — a
      state sums ~K county draws (true noise variance ×K) and `_7dav` averages
      the window (variance /window). Revisit if the by-eye review needs exact
      stderrs. NOTE: the shared `acq_operator` exports `NULL AS se`, so stderr
      currently reaches the long/versioning tables but not acquisition CSVs.
- [x] Initially report all locations, regardless of sample size
  - [ ] After we have the pipeline working locally, we are planning to plot all/most locations and judge by eye which have too much noise to report publicly
    - Inspection pathway: `uv run tools/etl_utils.py dump-table
      sleepcycle.sleepcycle_long_<file_ts> -o /tmp/sleepcycle_long.parquet`
      dumps any table to Parquet for a marimo notebook (`--query` to subset;
      `--profile` for non-local DBs).
- [x] We need to draw new noise quantiles per location-reference date, and reuse noise quantiles for every version (report date) of a given location-reference date
  - Each time we re-apply noise to a new version, need to recalculate the noise value to use based on the noise quantile and the updated sample size. (Changes in sample size should be minimal, and revisions aren't expected to happen past ~1 week.)
  - How to reuse noise? Regenerate from hash (e.g. use hash(location name + reference date) as seed and always take first noise) vs store noise quantiles. Stored seems less risky, but a little more difficult/more resources. Hashes are sensitive to format changes, etc
  - Leaning somewhat towards storing noise, but not strongly if it causes implementation complexity
  - On the other hand, hashes also have some extra complexity because we need to enforce formats, perhaps alert if revisions change values too much, etc.
  - [x] Resolution: using hashed noise.
- There are two additional ways of implementing adding noise:
  - back out numerators from provided percentages, add count-like noise (O(1)) to numerator, sum numerators, recalculate percentages, and store count-like noise directly (should be constant WRT sample size)
  - add fraction-like noise (O(1/n)) to provided percentages, back out numerators, sum numerators, recalculate percentages, and store noise quantiles (need to recalculate noise values for new ns)
  - I think the only reason to prefer #2 is for future generalization (e.g. if we have percentages with no sample sizes?). The math should work out the same
  - [x] Resolution: going with the first one, since it keeps the geomapping simple.
- [x] Issue: The asset hasn't been updating (not sure if Amaris fixed it). There are two tables, county_daily and delphi_cmu_county_daily. We were told to use delphi_cmu_county_daily, but its last_modified timestamp isn't updating. Workaround for now is perhaps to use the last_modified timestamp from county_daily but pull data from delphi_cmu_county_daily.
  - [x] Nat to ask Sleepcycle folks, but format almost the same between the two tables so shouldn't be hard to switch over if needed
  - [x] Resolution: we're now using `county_daily` for both timestamps and the data.

## TODO

Dmitry's TODOs to track partial implementation.

- [x] We need to add 7day smoothing signals as well. This is in addition to the
  regular non-smoothed signals. There is an existing SQL template in
  `calculate_moving_avg.sql`. We chose to to implement a separate `smooth_counts.sql`
  because it
- We need to get clear about thresholding vs censoring vs outlier management:
  - We are no longer dealing with continuous, unbounded random variables, so we
    no longer need to worry about outliers. Let's add a placeholder in case a
    future use needs it.
  - We definitely need to make sure the output, after noising, is non-negative.
  - Percentage indicators need to be truncated to a range: [0, 100] or [0,1].
    This needs to be done as a final step after geo-aggregation and 7-day
    smoothing.
  - We need to threshold on coarser geos once we've created them (and also
    noised county values, of course).
  - Censoring (NULL-ing out values where sample size is too small) is a separate
    question. Let's not implement it yet, but it would be nice to leave a
    placeholder where it can be added later.

- [x] The BigQuery pull command should be updated to have a WHERE clause to a
  timerange of data (last 6 months, provisionally), to reduce data volume. This
  depends on our understanding of the revision patterns.
  - Done. `pull_from_bigquery.sql` now filters `WHERE date >=
    DATE_SUB(CURRENT_DATE(), INTERVAL {{ lookback_months }} MONTH)`, driven by
    `CONST.BIGQUERY_LOOKBACK_MONTHS = 6` (param, not hard-coded). Source is
    **partitioned on `date` (DAY)**, so this prunes partitions — 6 months ≈ 450k
    of 3M rows (~85% cut).
  - Still provisional: the right lookback depends on how far back revisions
    reach. Open question flagged in constants.

- [x] **Switch the active/DP measure from `avg_cough` to `pct_cough_2_plus`.**
  - `ACTIVE_MEASURES` and `DP_NOISE_MEASURES` now use `pct_cough_2_plus`;
    `avg_cough` is explicitly left out of DP (unbounded average, max ~338, 10.7k
    nulls — its count back-out is a *sum*, sensitivity ≠ 1).
  - **Units fix (correctness/privacy):** `pct_cough_2_plus` is stored as a
    **[0,100] percentage** in source. `normalize` now scales it to [0,1] (`value
    / 100`, driven by `CONST.PERCENTAGE_MEASURES`) *before* the DP step —
    feeding a percentage straight in would make the backed-out count 100× too
    large and under-noise the release by 100×.
  - Correction to the note below: `pct_cough_2_plus` **does** exist in
    `county_daily` (my first `get_table().schema` read missed it;
    `INFORMATION_SCHEMA` confirms it). Both `county_daily` and the historical
    `delphi_cmu_county_daily` carry it.
  - Still open: `total_coughs` / `total_session_hours` are raw numerators in
    source — could noise a real count directly for a cough-rate signal, but
    that's a separate measure-design question (sensitivity = max coughs/person,
    not 1).

- [ ] Aggregation to levels other than state?

- [x] Noise Performance: A sample data drop contains about 3 million data
  points. TODO: measure how long this takes in the current implementations: pure
  Python, vectorized Python, SQL. Choose whichever is readable + fast enough.
  - Resolution: vectorized Python is already very fast, not a big concern.
  - TODO: Switch to SQL, to make Astro workers do less work?

- [ ] **Provision pgcrypto via a migration** before moving the DP step into SQL.
  Add a migration file with `CREATE EXTENSION IF NOT EXISTS pgcrypto;` to
  `include/sql/migrations/` (does not exist yet). The extension is a standard
  Postgres contrib, present in the data-postgres image and supported on
  RDS/Aurora (trusted since PG13, no parameter-group change / reboot — the same
  `CREATE EXTENSION` runs from local Docker to RDS). How do we handle localdev
  when it restarts?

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
smooth        7-day windowed mean of the counts (smooth_counts.sql)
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

> Privacy-unit vs smoothing window: `days_in_window` in `DP_NOISE_MEASURES` is the
> **privacy unit** (person-day at 1), and is unrelated to the 7-day **smoothing**
> window, which is post-processing and spends no budget. Don't conflate them.

### Differential Privacy

See differential privacy design notes in [`DIFFERENTIAL_PRIVACY.md`](DIFFERENTIAL_PRIVACY.md). The
current plan is to implement the DP step in SQL using Postgres pgcrypto's
`gen_random_bytes` for noise generation, with a Python back-out implementation
for testing and validation.

### Notebooks

There is an R notebook `short_simulations.Rmd` in this directory, which contains
some of Nat's experiments and demos for the differential privacy mechanism.
There is a port of that to a Python [Marimo notebook](https://marimo.io)
`short_simulations.py`.

```sh
uv pip install marimo
uv run marimo edit dags/delphi_sleepcycle/docs/short_simulations.py --sandbox
```
