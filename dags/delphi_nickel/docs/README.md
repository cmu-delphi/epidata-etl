# Nickel

The indicator is called **Nickel**. The code, Postgres schemas, DAG ids, S3
prefix, and SFTP connection id use `nickel` (migration 0013 moved the schemas).
The vendor's own identifiers live in deployment config, see
[Vendor name leftovers](#vendor-name-leftovers).
The source queries under `queries/` run on the vendor's side and fail as
written: find and replace `patient_id` with the vendor's patient identifier
column before running them.

High-level design goals, publishing restrictions, and the source queries are in
[the spec doc](../INDICATOR_ANALYSIS_SUMMARY.md). Repo-wide mechanics are in
[`docs/DIFFERENTIAL_PRIVACY.md`](../../../docs/DIFFERENTIAL_PRIVACY.md),
[`docs/SMOOTHING.md`](../../../docs/SMOOTHING.md), and
[`docs/PERFORMANCE.md`](../../../docs/PERFORMANCE.md) (long vs. wide table
shapes). This file covers nickel itself: pipeline wiring, assumptions, and the
reasoning behind the step ordering.

## Pipeline structure

`nickel_asset.py` lands one vendor Parquet per pull in S3;
`nickel.py` (DAG `nickel`) is triggered by that asset and runs:

```
fingerprint_nickel_drop  DuckDB: encounters per (zip, encountertype) over two mature quarters
                    -> nickel.drop_fingerprints; fails the run if the zip attribution moved
load_normalized_table  DuckDB: raw Parquet -> filter + clean + pivot encountertype
                    -> wide signal x encountertype columns -> pull_data_normalized_{source_date}
geomap county       zip -> county, one wide count-like call -> nickel_long_county_*
                    (no primary key -- see below)
DP noise            PRF-keyed Laplace on DAILY county numerator counts -> nickel_long_county_noised_*
geomap other geos   county -> msa/hrr/state, then state -> hhs/census_*/nation, long, per
                    target geo; published series only -> nickel_long_all_geos_*
calculate_7d_sums   one wide 7-day SUM window pass over value/denom/noise_var -> summed_pull_data_normalized_*
calc_percent_positive  numerator/denominator -> percent + Wilson CI, clipped
versioning          SCD2 ingest of the percent table
cleanup             drop the per-run intermediates
```

### Normalize in DuckDB, before Postgres

Only ~6% of raw rows survive normalization (a 264M-row snapshot keeps ~16M:
most rows are raw, un-grouped encountertype codes or pre-cutoff dates).
`load_normalized_table` runs `normalize_nickel_parquet.sql` (DuckDB
dialect) over the downloaded Parquet as the loader's `select_sql`, so only the
normalized wide rows reach Postgres.
The old path loaded every raw row, `DELETE`d most of them, then rewrote the
rest about ten times in Postgres; on RDS with concurrent backfill runs that
took 3-5 hours per run before geomapping started.
The DuckDB query takes under a minute and peaks at ~1.1GB RSS under the
loader's 1GB `memory_limit` (it spills next to the downloaded file past that;
512MB runs out of memory).
The task runs on the `s3-to-sql` queue, one task per worker, so that memory
is not shared with other tasks on the worker.

The published output is the percent-positive table
(`derived_perc_pos_and_std_{source_date}`, `PERC_POS_TABLE_COLUMN_TYPES`), not
the count tables.

### Time window

Every vendor pull carries all of history, but a run only processes `time_window_days` days back from the pull's source date.
Normalize drops older rows, and versioning compares only that span, so older rows keep their last published version.
The default, `TIME_WINDOW_DAYS`, is 90 published days plus 6 warm-up days.
The smoother drops each series' first 6 days, so the warm-up gives the oldest published day a full 7-day window.

Inside the window, values match a full-history run: DP noise is keyed per row, and smoothing and geo aggregation work per series and per day.
One exception: a series with no data on the window's first day loses up to 6 more days at the oldest edge.
Versioning never deletes, so those days keep their previous value.

Why 90 days: comparing the 08-07 and 08-28 pulls, reporting lag settled within about 30 days, so 90 leaves margin.
The vendor also shifts older history by about 1% per pull at every age, which no window captures.
A full-history run (`time_window_days = -1`) refreshes it, back to `REFERENCE_DATE_CUTOFF`.
Backfills run their first pull this way to bootstrap history, unless `bootstrap_full_history` is off.

### History load

A history load fills in all of history from one pull, as one version.
Later pulls only re-version the last `PUBLISH_WINDOW_DAYS`, so older dates keep that single version.
One pipeline run over the whole pull is too big, so the load splits it into date chunks.

Run `nickel_asset_backfill` with `history_chunk_days > 0`, for example 180.
It takes only the latest pull in `start_date`..`end_date` and emits one asset event per chunk, from the pull's source date back to `history_start_date`.
Every chunk is versioned under the pull's source date.
Chunks of one pull get their own table suffix (`{source_date}_{chunk_start}`) and run-queue key, so they can not collide.

Each chunk reads `CHUNK_PAD_DAYS` (28) extra days on each side, clamped to the pull date, and `calculate_7d_sums` cuts the smoothed rows back to the chunk.
The smoother starts and ends each series at its own first and last real day.
Without the pad, a series with a hole at a chunk edge would lose its first day or two in that chunk.
With the pad, chunked output equals one full run, except for a series that resumes after a gap longer than the pad, right at a chunk edge.
That series loses at most 2 days at the resume (see `test_history_chunk_smoothing.py`).

Chunks go newest first.
The versioning ledger check fails if the first ingest into an empty versioned table writes no rows, and the oldest chunks are almost empty: vendor coverage starts in 2015.
Keep `max_concurrent_pipeline_runs` at 1 so that order holds.

### Drop fingerprint

The vendor attributes encounters to zips through the provider's NPI address, and that attribution has moved under us without notice.
On 2026-10-16 the drop put the same encounters (national total +0.14%) into different zips than the 2026-10-09 drop: 1,645 PO-box zips carrying 1.16M encounters vanished and the encounters reappeared in street and campus zips, so state series shifted by up to 20% at every age of the data.
Reading every drop on one fixed, mature window showed three attribution regimes in ten weeks (Aug 7-14, Aug 28-Oct 9, Oct 16 on) plus two steps of panel growth (Oct 2 and Oct 9).
Each lands in all of history at once, which the revision plots show as a flat, non-decaying spread.

`fingerprint_nickel_drop` catches the next one the week it lands.
It runs before `load_normalized_table` and aggregates the raw drop in DuckDB to encounters per `(zip, encountertype)` over the two latest calendar quarters that ended at least `FINGERPRINT_MATURITY_DAYS` (91) before the drop, so reporting lag plays no part.
Every drop carries all of history, so the same quarters can be read from any drop; two quarters mean consecutive drops always share one across a rollover.
A drop with no encounters in either quarter is incomplete and fails outright.
The rows go to `nickel.drop_fingerprints` (persistent, about 60K rows per drop) with `accepted = FALSE`.

The drop is compared with the nearest **accepted** drop on the latest window both carry.
The measure is the share of encounter mass that sits in different zips, `sum|a - b| / mean(sum a, sum b)`: 0 for identical attribution, 2 for disjoint.
Between drops with the same attribution it is 0.1%-0.4%; the re-attributions were 8%-38% and the panel growth 10%.
At or under `MAX_ATTRIBUTION_DRIFT` (2%) the drop is marked accepted and becomes a baseline.
Above it the task fails with both file names and the numbers, nothing is normalized or versioned, and the drop stays unaccepted, so the next drop is still compared against the last accepted attribution rather than the rejected one.
To publish the drop anyway, set the Airflow Variable `nickel_accept_attribution_drift` to its YYYYMMDD source date and clear the task; that accepts it and makes it the baseline from then on.

"Nearest" rather than "previous" because a backfill runs several drops at once and nothing orders them before this task.
Whichever drop of a pair runs first is accepted unchecked (there is nothing to compare it with), and the other is compared against it, so a regime boundary between two drops is flagged on whichever side runs later.
The very first drop in an environment is accepted the same way.
A drop that shares no mature window with any accepted drop (a gap longer than a quarter) is accepted with a warning.
History-load chunks skip the task; their pull was fingerprinted by its regular run.

The task downloads the drop a second time (the loader downloads it again for normalize); in-region that is seconds, and it keeps the shared loader untouched.

### Only published series are smoothed

The percent step publishes every series of the uncensored geos (hhs, census_region, census_division, nation) plus the series listed in `utils/geo_keep_list.csv` (county, msa, hrr and state keys that are published anyway).
`nickel_geomapping_other_geos` applies that same filter when it builds the all-geos table, so smoothing and the percent step only see published series.
On the 20260814 snapshot that is ~6,300 of the ~293,000 series the geomaps produce, or 3.6M rows instead of 88M.
Smoothing is per series (every CTE in `smooth_long_table.sql` partitions by the series key), so this changes no published value.
What it removes is the smoothed intermediate for the censored, non-keep-list series, which the cleanup task dropped anyway.
`postprocess_to_percent.sql` keeps its own copy of the filter as the publish gate, so publication does not depend on this performance step.

### Count space

Everything from `normalize` through smoothing stays in count space: each row
carries a numerator count (`value`), a denominator count (`denom`), and
`noise_var`. Percent positivity is computed once, at the end. Counts are
additive, so geo-aggregation and the 7-day window are exact linear sums, and
the only non-linear step (clipping to [0, 100]) runs last, where it cannot
bias an upstream aggregate. Same shape as sleepcycle, except nickel carries
the denominator as a column rather than as its own measure row (see
`LONG_TABLE_COLUMN_TYPES`). `calc_percent_positive` needs no self-join, but
the shared geomap/smoothing SQL has to carry `denom` alongside `value`.

### Wide vs. long, per step

The rule and the benchmarks behind it are in
[`docs/PERFORMANCE.md`](../../../docs/PERFORMANCE.md). In nickel:

- **zip → county geomap: wide.** One `run_geomap` call passes all
  `SIGNAL_ENCOUNTERTYPE_COLUMNS` as `data_col`, aggregating every signal and
  denominator in a single scan of the normalized table. Safe because the
  mapping is fill-zero: each column's `SUM` skips its own NULLs, and
  `filter_conditions` stays `TRUE` (a per-signal `WHERE` would drop whole rows
  and re-couple the columns). This replaced a per-signal loop that re-geomapped
  each denominator once per paired signal, and a melt/pivot pair that scanned
  14× the rows and benched slower.
- **county → other geos geomap: long.** The table is long by then, so one call
  per target geo covers every signal, grouped by
  `signal, age_group, time_value`.
- **Smoothing: wide, one pass.** `smooth_long_table` smooths `value`,
  `denom`, and `noise_var` as three `value_cols` over one shared scaffold,
  each gated on its own present count. Long (melt -> smooth with `measure`
  as a partition -> pivot) is only needed when the columns' presence
  patterns differ, and here they cannot: `value` and `denom` are zero-filled
  at county, so they are present on every row, and `noise_var` is either
  present on every row of a signal (noised) or on none (passthrough, where
  it stays NULL either way). The two shapes produce bit-identical output
  (checked on a 3.2M-row subset). Long melted ~88M rows into ~263M and took
  over 95 minutes locally; wide is one pass over the ~88M.

### Nested geos

Every state maps to exactly one hhs region, census region, census division, and the nation (crosswalk weight 1).
Those four geos therefore aggregate the state table (~2.6M rows) instead of the county table (~57M rows): ~10s each instead of ~400s.
The sums equal the county-based sums up to float summation order (~1e-13 relative, far below versioning's `value_tolerance` of ~1.5e-8), and `noise_var` still adds exactly, since weight-1 sums of sums are sums.
`raise_on_non_nested_geos` checks the pinned crosswalk at run time and fails the task if any state is missing from, or split across, one of these geos.

### Step ordering

**geomap → DP noise → geomap → smooth → percent.** Why each step sits where it
does:

- **County is the DP noise anchor.** Noise is drawn once per
  `(county, day, age_group, signal)`, where the L1 sensitivity Δ=1 holds.
  County beats zip because ~3,143 counties accumulate less noise variance than
  ~10,600 zips for rare signals. Everything after the noise step (the second
  geomap, the 7-day sum) is linear post-processing on already-noised counts:
  it spends no extra privacy budget and averages the noise down. The two
  linear steps commute with each other.
- **Geomap before smooth (repo-wide invariant).** These do not commute,
  because of the `min_required` presence gate. At zip granularity, every zip
  in a low-provider-count state can independently miss the 5-of-7 gate in the
  same week (reporting backfill lag), collapsing the state total to zero and
  spiking it back once the zips backfill. That is an artifact, not smoothing. Gating
  the already-aggregated daily series instead means a collapse requires the
  whole geo's combined reporting to miss.
- **Clip last.** Noise lands on the numerator only, so a low-volume row's
  noised proportion can leave [0, 1]. Counts stay un-clipped through every
  sum; `calculate_percent_positive.sql` clips at publish time.

## Assumptions and contracts

- **Raw rows are unique on the key columns.** The count stage tables have no
  primary key: index maintenance dominated the bulk geomap insert and the
  smoothing refill, and no run ever tripped the old PK. A raw-data uniqueness
  check is planned for the validation pass instead.
- **The big intermediates have autovacuum off.** The county, noised, and
  all-geos tables are written once, read by the next step, and dropped.
  An insert-triggered autovacuum of ~57M rows otherwise runs during those
  reads (it doubled the county step locally). Steps that need planner stats
  `ANALYZE` by hand.
- **fill-zero, not fill-average.** Coverage of this source is poor enough that
  fill-average would mislead, and fill-zero keeps numerators and denominators
  on the same count-like `SUM` path. `map_count_like.sql`'s `SUM` returns NULL
  (not 0) when every contributing zip is NULL for a measure, common at county
  granularity, and other pipelines rely on that NULL, so the shared template
  can't COALESCE it; `nickel_geomapping_county` enforces the zero-fill at
  insert instead. That `COALESCE(..., 0)` is a daily zero-fill on raw
  pre-smoothing counts ("no zip in this county reported that day"), not a
  stand-in for the insufficient-window gate, which runs later on the
  aggregated series.
- **Incomplete windows are dropped, not published.** `calculate_7d_sums`
  deletes the rows `min_required` NULLed. `noise_var` rides every noised
  numerator's row and is SUMmed alongside `value`, so it gates identically;
  passthrough signals carry NULL `noise_var` throughout (COALESCEd to 0 in the
  CI). A `value`/`denom` NULL is therefore the complete criterion.
- **`denom` is treated as exact / public.** DP noise never touches it, and its
  own sampling variance is not folded into the CI.
- **`geo_type` is not part of the DP row key.** `geo_value`s don't overlap
  across nickel's geo types (state abbreviations, FIPS, MSA/HRR codes, "US"),
  so `DP_KEY_COLS` omits it.
- **Rows with `denom <= 0` are not published.** Wilson is undefined at n=0 and
  a zero-denominator percent is meaningless.
- **Unknown-age counts fold into `age_group = 'All'`, then drop.**
  Normalization builds an "All" stratum whose `GROUP BY` omits `age_group`
  entirely, so NULL-age rows join the real buckets rather than forming their
  own; the NULL-age rows are then deleted, so no "unknown age" category leaks
  downstream.

## Differential privacy

Mechanism, re-noise knobs, and the new-pipeline checklist are in the repo-wide
[`docs/DIFFERENTIAL_PRIVACY.md`](../../../docs/DIFFERENTIAL_PRIVACY.md);
the implementation is `dags/common/pipeline/utils/dp_noise.py`. Nickel's
wiring:

- `DP_CONFIGS` is time-varying, keyed on `source_time`, so re-running an old
  snapshot reproduces its original noise. The DP step is stateless:
  output = f(county rows, secret key, resolved config).
- The PRF source key is `f"{get_dp_source_key_base()}-{config.key_epoch}"`:
  domain separation from other sources, with `key_epoch` as the re-release
  counter.
- Only the `value` (numerator) column is perturbed. Denominator signals (the
  self-mapped `total_encounters_*` entries in `SIGNAL_ENCOUNTERTYPE_COLUMNS`)
  plus the explicit `UNNOISED_MEASURES` allowlist (empty today) pass through
  un-noised, with no variance row -- their `noise_var` stays NULL and the CI
  coalesces it to 0. Any other signal missing from the config hard-fails in
  the pre-flight `raise_on_invalid_measures` check.

### TODO: epsilon is not agreed yet

**`DP_CONFIGS` ships ε = 1/3 per noised signal as a placeholder, not the
decided budget.** It disagrees with the spec doc, which says ε = 4, and
neither figure accounts for composition across nickel's signals. To settle
before release:

- **Total budget, and over what unit of protection?** Sleepcycle protects a
  `w`-day window per user (w-event DP, w=7) and divides ε_total over both
  measures and the window, so `ε = ε_total/(2·7)`. Nickel splits nothing:
  every one of the 15 `NOISED_SIGNALS` gets ε = 1/3 independently, and there is
  no privacy window at all. Decide whether nickel adopts the same w-event
  framing.
- **How do the signals compose?** The per-person-day spend is the sum of the
  epsilons over every row that person-day can influence. Two easy-to-miss
  multipliers:
  - *Pathogens.* One encounter tested for several pathogens lands in several
    signals at once (`flu1_ed` and `covid_ed`, and so on). To the extent co-testing
    happens, those epsilons add rather than being alternatives.
  - *Age groups.* Normalization emits an `age_group = 'All'` stratum in
    addition to the person's real age bucket, so every person-day appears in
    two rows per signal and pays twice. Sleepcycle has no analogous duplicated
    stratum.
- **Is Δ=1 right per (signal, encountertype)?** The spec doc asserts Δ=1 for
  county numerator counts. Confirm that holds given the "All" stratum and
  multi-pathogen encounters above: a single person-day shifting two rows by 1
  is not the same as Δ=1 on one row.
- **Low-count geos.** Unlike sleepcycle, nickel has no geo keep-list and
  publishes every location regardless of sample size. The spec doc flags this
  as open too ("plot all/most locations and judge by eye"). Whatever ε is
  chosen, decide alongside it whether nickel needs a keep-list.

Until this is resolved, treat nickel's DP output as not-yet-releasable.

### noise_var propagation into the CI

`noise_long_table` emits each noised signal's count-space variance
(`2b²` per daily county draw) as its own `<signal>_noise_var` measure row;
`dp_noise_nickel_table` folds that row back onto its numerator's wide row,
row-aligned like `denom`. Independent draws mean variances add, so the
county→geo aggregation and the 7-day sum both `SUM` it alongside `value` (a
plain data column there, a melted measure in the smoother, with no DP-specific
plumbing), and `calculate_percent_positive.sql` folds it into the Wilson score
equation as `c = noise_var / n²` (count-space variance converted to proportion
space).

One approximation: `map_count_like.sql` applies the same population weight to
every data column, so summing `noise_var` linearly is exact only for nested
county→geo mappings (weight 1: state, msa, hhs, census_region/division,
nation in the 20200101 crosswalk). For split-county hrr the strictly-correct
term is `Σ w²·var`. This affects only the CI *width* of hrr.

## Confidence intervals

`calculate_percent_positive.sql` publishes an asymmetric **Wilson score
interval** (z = 1.645, 90% level) with the DP noise variance folded in,
matching sleepcycle's `postprocess_to_percent.sql`. Wilson is well-behaved
near 0/1 and for small n, where the DP perturbation dominates, so we publish
both bounds rather than a single symmetric SE. The derivation and the closed
form are in that file's header comment.

## Temporary scaffolding

The `reference_date_cutoff` filter in `normalize_nickel_parquet.sql` and
`CONST.REFERENCE_DATE_CUTOFF` exist only so an oversized ~203M-row snapshot
fits through the pipeline in one run.
Backfill the older `reference_date`s separately, then delete both.
With the time window in place, the cutoff only bounds full-history runs (`time_window_days = -1`).

## Raw parquet schema

The pipeline ingests one large Parquet file per pull, landed at
`nickel/{YYYYMMDD}/pull_data_{YYYYMMDDTHHMMSS}.parquet`. It is the raw,
un-normalized extract: one row per
`(state, zip, age_group, encountertype, reference_date)` cell, with
per-pathogen positive-lab counts alongside a total encounter count. A recent
pull held ~203M rows in a ~1 GB file.

| Column | Type | Description |
| --- | --- | --- |
| `state` | String | US state / territory two-letter code (also military `AA`/`AE`/`AP`). ~59 distinct; occasionally null. |
| `zip` | String | 5-digit ZIP code (kept as text to preserve leading zeros). ~17k distinct; occasionally null. |
| `age_group` | String | One of `<1`, `1-4`, `5-17`, `18-49`, `50-64`, `65+`. Null when age is unknown. (The two youngest groups, '<1' and '1-4', are combined into a single group '0-4' in the `normalize` step of the pipeline.) |
| `encountertype` | String | Encounter setting. Raw two-letter codes (`AV`, `ED`, `IP`, `TH`, `OA`, `IS`, `OS`, `IC`, `OT`) plus the grouped `delphi_ED`, `delphi_IP`, `delphi_OP` buckets. Null for un-grouped rows. See note below. |
| `reference_date` | Date | The date the encounters/labs are attributed to. The pipeline's time column, mapped to `time_value` downstream. |
| `total_encounters` | Int64 | Count of encounters in the cell, the denominator for percent-positivity. Range observed 0–~52k. |
| `flu1` | Int64 | Positive influenza labs in the cell. |
| `resp_synd` | Int64 | Positive respiratory-syndrome labs in the cell. |
| `rsv` | Int64 | Positive RSV labs in the cell. |
| `covid` | Int64 | Positive COVID-19 labs in the cell. |
| `diarrhea` | Int64 | Positive diarrhea/GI labs in the cell. |

The pathogen columns are numerators; `total_encounters` is the shared
denominator.

### `encountertype`

The raw two-letter codes are retained for archival only. The pipeline reports
on the grouped encounter type the source query builds:

- `delphi_IP` ← `IP`
- `delphi_OP` ← `TH`, `AV`, `OA`
- `delphi_ED` ← `ED`, `OS`

`IS` (Non-Acute Institutional Stay), `IC` (Institutional Professional Consult),
and `OT` (Other) are never grouped into a `delphi_*` bucket and are dropped at
normalization. See `ENCOUNTERTYPES_MAP` in `utils/constants.py` and the
`encountertype` CASE in
`dags/delphi_nickel/queries/encounters_pos_lab_in_numer_age_groups_*.sql`.

### Data quality

- `reference_date` can contain junk sentinel values far outside the real range
  (e.g. `1840-12-31`, and `2027-07-15`, a date a year ahead standing in for
  NULL). Normalization drops future dates and anything before 2010-01-01;
  filter on `reference_date` when subsetting by hand.
- `age_group` and `encountertype` are the most frequently null columns.
- ZIP codes round-trip through an int64 Parquet column upstream, so genuine
  zip5s with leading zeros (Holtsville NY 00501/00544, New England,
  mid-Atlantic, PR/VI) arrive as 3- or 4-character strings and are left-padded
  at normalization. Zip always comes from `dim_npi_hcp_address`, never the
  `patient` table, so these are genuine zip5s rather than ZIP3-censored
  patient zips (which would need filtering out, not padding). See step 1 of
  `include/sql/nickel/normalize_nickel_parquet.sql`.

## Vendor name leftovers

The vendor's own identifiers are deployment config, not code:

- **DP source key**: `get_dp_source_key_base()` reads the `NICKEL_DP_SOURCE_KEY_BASE` environment variable (the deployment's Environment Variables tab in the Astro UI, `.env/.dev.env` locally).
  The label feeds the PRF, so a different value re-draws every noise value: each deployment keeps the value it already noised with.
  To re-draw noise on purpose, bump `key_epoch` in `DP_CONFIGS`.
- **SFTP host**: the `nickel_default` connection.
- **Vendor-side queries** under `queries/`: they fail as written; find and replace `patient_id` with the vendor's patient identifier column before running them on their platform.

The `raw_file_name` of ledger rows written before the S3 move records the key as it was then.
