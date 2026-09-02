# Design choices for Quartz COVID-19 Antigen Tests

<!--
After filling this out, place in folder with the relevant dag.
It will act as a record of our decisions and be useful for future reference.
-->

### Short description of raw data

<!--
What is the format of the raw data?
Where do we fetch it from?
What observations do we get?
etc
-->

Quartz sends Delphi daily CSV exports of "Instrument" point-of-care SARS-CoV-2 antigen test results. This used to arrive over a private IMAP mailbox; covidcast-indicators' current `quartz_covidtest` package reads from a private S3 bucket instead, and that's what this pipeline follows. Acquisition itself still happens outside this repo: some external, non-Airflow process drops raw daily CSVs into a "stash" bucket at `quartz-sars/{YYYY_MM_DD_HH_MM}/*.csv`, and this DAG just watches for new drops. The connection for that bucket is `quartz_default` (renamed from `quartz_stash` to match the rest of the repo's one-connection-per-source naming -- it's shared with `delphi_quartz_flu`, not covid-specific).

We got real credentials on 2026-09-02 and have since run the full pipeline against real data -- see Validation below for what that turned up.

**Two unrelated "Quartz" pipelines exist in Delphi's history**, easy to mix up:
1. A legacy **flu-only**, HHS-region, weekly pipeline in `delphi-epidata/src/acquisition/quartz/` feeding the private `quartz` MySQL table. Dead since 2020w15. One metric (avg tests/device), no percent-positive, no age breakdown. Not what this pipeline replicates.
2. The **COVID-19 antigen-test** pipeline, a `covidcast-indicators` Python package (`quartz_covidtest`) producing the real `covid_ag_*` covidcast signals (percent-positive by age group, county/state/HRR/MSA/nation, 7-day smoothed). This is what `quartz_covid` replicates. (A parallel `flu_ag` variant existed in the same package family until its code was deleted in 2023; per the user's decision this pipeline doesn't try to reconstruct it -- see `dags/delphi_quartz_flu`, left as its pre-existing raw-ingest-only skeleton.)

Raw column schema (per covidcast-indicators' current test fixture):
```
DeviceSerNum,TestDate,Facility,City,State,Zip,PatientAge,Result1,Result2,OverallResult,
County,FacilityType,Assay,SCO1,SCO2,CLN,CSN,InstrType,StorageDate,ResultId,SarsTestNumber
```
This repo's `ALL_SOURCE_COLUMNS` also keeps `Result3`/`SCO3`/`TestNumber` (an older, slightly wider column set from a combo-assay era -- see "Historical `Result3` ambiguity" below). Extra unused columns are harmless, so they stay rather than getting trimmed.

Only 5 raw fields get read by any transform code, in either delphi-epidata or covidcast-indicators: `DeviceSerNum` (device id), `TestDate`+`StorageDate` (receipt-date fix), `Zip` (geo), `PatientAge` (age bucket), `OverallResult` (positive/negative). Everything else (`Assay`, `County`, `FacilityType`, `SCO*`, `CLN`, `CSN`, `InstrType`, `ResultId`, `TestNumber`, `Result1`/`Result2`/`Result3`) goes unused. In particular `Assay` is never read anywhere, so there's no existing logic to port for telling single-assay apart from combo flu+COVID Instrument cards -- if that distinction ever matters, it needs to be designed from scratch.

**Historical `Result3`/`SARSResult` ambiguity**: covidcast-indicators' git history shows a period (~mid-2021, since reverted) of real uncertainty over whether `OverallResult` or a `Result3` field was the correct SARS-specific positivity signal on combo-assay cards. The version that survives today always uses `OverallResult`, and this pipeline does the same -- flag this if combo-assay data ever needs revisiting.

### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

Public, matching the live `covid_ag_*` covidcast signals. Privacy is handled via a minimum-sample-size suppression rule (`MIN_OBS`, below) instead of DP: small cells get dropped entirely rather than published with wide error bars.

### Values

<!--
What columns are available (names, meaning, data types)?
Which do we want to mirror, and back up but not mirror?
What are the units of the raw data?
Which units to we want to keep vs transform (e.g. percents to proportions)?
-->

Per `(geo_type, geo_value, time_value)`, for each of 7 age groups (`total, age_0_4, age_5_17, age_18_49, age_50_64, age_65plus, age_0_17`):

| Signal | Meaning |
| --- | --- |
| `covid_ag_num_tests[_age_*]` | Total valid test records (any non-blank `OverallResult`, including "invalid" -- matches upstream's `.count()` semantics) |
| `covid_ag_num_positive[_age_*]` | Test records with `OverallResult == "positive"` |
| `covid_ag_raw_pct_positive[_age_*]` | Jeffreys-corrected same-day percent positive |
| `covid_ag_smoothed_pct_positive[_age_*]` | 7-day-pooled (+ parent-state-borrowed at county level) percent positive |

`age_0_17` is a derived union of `age_0_4`+`age_5_17`, not a disjoint bucket -- matches upstream, which does a second overlapping pass over the same rows. Missing-age rows get no age bucket but still count toward `total`.

**Age binning** (ported from `pull.py`): `<1` -> 0.5, `>85` -> 100, otherwise parsed as a plain number; buckets are `age_years < 5 / [5,18) / [18,50) / [50,65) / >=65`.

**Jeffreys-corrected proportion** (ported from `data_tools.raw_positive_prop` -- not the plain `100*x/n` some docs describe):
```
p = 100 * (positive + 0.5) / (tests + 1)
```
Same formula for both raw and smoothed signals; smoothed just pools `tests`/`positive` over a window first.

We publish `num_tests`/`num_positive` themselves as signals too, even though upstream doesn't export these as covidcast signals directly (it only needs them internally for smoothing). This repo's versioning system has no separate "sample_size" column, so publishing them gives consumers real visibility into the sample size behind each percentage, and lets the smoothed-signal computation read back trailing history without a bespoke side-channel (see "Order of processing" below).

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

Not published as its own signal, though `num_tests`/`num_positive` let a consumer derive the same binomial standard error upstream computes (`se = 100*sqrt(p'(1-p')/n)`) themselves. Could add an explicit `covid_ag_raw_pct_positive_se[_age_*]` signal later if it's wanted.

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

- **Period covered per row**: one calendar day.
- **Cadence**: daily, per drop in the stash bucket.
- **Coverage start**: 2020-05-26 per upstream's `export_start_date`/`pull_start_date` floor -- matches both upstream's own `params.json` and the real bucket's earliest folder (`quartz-sars/2020_05_26/`). Not enforced in code, and not actually reachable yet either: everything from that date through 2020-12-09 is in the legacy range-file shape `list_stash_drops` currently skips (see Validation), so this pipeline's real effective coverage start today is 2020-12-10.
- **Revisions**: real ones happen whenever a later day's drop pools back over an earlier `time_value` during smoothing. This pipeline's bitemporal versioning tracks `report_ts_nominal` as the *receipt* date (when the stash drop landed), not any Quartz-internal "issue" concept.

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

**Implemented**: `nation`, `hhs`, `state`, `county` -- zip-level raw data mapped through this repo's existing crosswalk system (`dags/common/pipeline/operators/geomap_operator.run_geomap`, `rate_like=False`, i.e. population-weighted sums of counts, zero-filled for missing geos), reusing the already-registered `CROSSWALK_VERSION = 20251017`. No new crosswalk work was needed -- `zip` is already a registered `from_code` with pairs to every target geo used here, and more.

**Not implemented (documented, not forgotten)**:
- **msa/hrr**: the crosswalk already has `zip -> msa` and `zip -> hrr` pairs, so extending `GEO_LEVELS` is mostly mechanical, except for the parent-state lookup smoothing's borrowing step needs (below) -- `insert_smoothed_signal_county.sql`'s `parent_state` CTE would need generalizing from "county" to "msa"/"hrr" (same query shape, different `to_type` in the crosswalk join). Left out to bound scope for this pass.
- **Megacounties**: upstream collapses counties below `MIN_OBS/2` (smoothed) or `MIN_OBS` (raw) into a synthetic per-state "rest of county" fips (`SS000`) before suppression, so very small counties still contribute something instead of vanishing. Not implemented here -- small counties just get suppressed outright. A real behavioral gap versus upstream, not just a missing nice-to-have.
- **Zip -> HRR population weighting**: upstream's `GeoMapper` does *not* population-weight the zip->HRR mapping specifically, unlike every other zip mapping used here. Doesn't matter yet since msa/hrr aren't implemented, but worth knowing before adding HRR: `run_geomap` has no "unweighted" mode, so HRR would need either a dedicated code path or a documented, deliberate deviation.

### Privacy and censoring

<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

`MIN_OBS = 50`, ported verbatim from `quartz_covidtest/constants.py`: a cell (raw or smoothed, any geo/age) with fewer than 50 pooled tests doesn't get published at all -- no row, not a null or zero placeholder. Applies the same way before and after temporal pooling/geographic borrowing.

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
Implementation-wise, smoothing goes through the shared macro — see docs/SMOOTHING.md.
-->

7-day trailing sum of `num_tests`/`num_positive` (not of the percentage itself), then the same Jeffreys formula -- ported from `data_tools.smoothed_positive_prop`. Not implemented via this repo's shared `smooth_long_table.sql` macro: that macro averages a single already-computed value column over a scaffolded date range, but this needs to sum two raw count columns before re-deriving a ratio, and for county blend in a parent geo's pooled sums first. That didn't fit the macro's shape without contorting it, so it's dedicated SQL instead (`insert_smoothed_signal.sql` / `insert_smoothed_signal_county.sql`).

**Geographic borrowing** (county only, ported from `data_tools._geographical_pooling` + `geo_maps.add_parent_state`): when a county's own 7-day-pooled test count is below `MIN_OBS`, blend in a fraction of its parent state's pooled counts. The parent state is whichever state gets the largest population share of that county's own zips, computed directly from the zip crosswalk rather than a separate fips->state table. The borrow fraction is capped by the county's own pooled test count, not by the shortfall to `MIN_OBS`: `borrow_tests = min(max(MIN_OBS - own_tests, 0), own_tests)`, `borrow_prop = borrow_tests / parent_tests`. That's exactly what upstream does -- double-checked against covidcast-indicators' actual formula since the cap isn't obvious on first read -- and it means a very small county can't necessarily reach `MIN_OBS` through borrowing alone. Still the most intricate piece of this port, and as of one real day of data (see Validation), still the least exercised against anything real: smoothing needs a 7-day window before borrowing even kicks in, so this needs more days of real drops before it's actually been tested.

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

#### Asset pipeline (`quartz_covid_asset_ingestion`) -- structurally different from every other source in this repo

There's no fetch to perform: `check_for_updates` polls the `quartz_default` connection's bucket for a drop folder (`quartz-sars/{YYYY_MM_DD_HH_MM}/`) newer than the last one already copied, then `pull_from_stash` re-homes that single CSV into our own managed lake (`load_from_s3_to_s3`, a generic helper in `dags/common/asset/utils/data_loading.py`) under our own naming convention. From there it's an ordinary `S3FileMetadata`-tracked asset. The drop folder's own timestamp, not copy time, becomes both the lake file's `source_date` folder and its embedded delphi_ts, so `report_ts_nominal` downstream is the drop's real receipt time.

#### Pipeline (`quartz_covid`)

1. **Pull** (existing `S3ToPostgresOperator` step, kept from the pre-existing skeleton): raw CSV into a staging table, typed per `ALL_SOURCE_COLUMNS`.
2. **Normalize** (`normalize_table.sql`): clean `zip5` (strip ZIP+4), bin `age_years`, compute `is_positive`/`is_valid_test`, and the receipt-date fix (drop rows where `StorageDate < TestDate`; use `StorageDate` instead of `TestDate` when it's >90 days later).
3. **Aggregate by zip** (`aggregate_by_zip.sql`): one row per `(zip5, time_value)` with `num_tests_{age}`/`num_positive_{age}` for all 7 age groups (14 columns).
4. **Geomap** (`geomap_all_levels`, one `run_geomap` call per geo level covering all 14 count columns at once): zip -> nation/hhs/state/county.
5. **Insert signals** (`insert_all_signals`): per `(geo_res, age_label)`, insert `num_tests`/`num_positive`/`raw_pct_positive` (`insert_raw_signal.sql`), then -- if the versioned table already exists -- the smoothed signal (`insert_smoothed_signal.sql`, or `insert_smoothed_signal_county.sql` for county).
6. **Version** (`make_versioning_tasks`).
7. **Cleanup**: drop temp staging tables.

**Why the smoothed signal reads from the versioned table mid-pipeline** (a pattern not used elsewhere in this repo): Quartz data arrives one day at a time, but smoothing needs a trailing 7-day window. Unlike flusurv/rvdss, which resubmit a full snapshot every run and let the versioning system's own diffing handle everything, there's no "give me the last 6 days" re-fetch here -- the stash only ever has today's drop. So `insert_smoothed_signal*.sql` unions today's freshly-aggregated counts (from this run's own staging table) with the previous 6 days' counts read back from `{pipeline}_versioned.main_latest` (stored there as `num_tests`/`num_positive` by prior runs), sums both over a 7-day window, then applies Jeffreys. On a brand-new install the versioned table doesn't exist yet on the very first run -- it gets created by that same run's own `make_versioning_tasks` step, later -- so `insert_all_signals` checks for that and just skips smoothed signals for that first day, which is also the factually correct thing to do (there's no real 7-day window yet). This read-from-versioned-table pattern is new for this codebase and deserves a careful look; see Validation for how it's been checked so far.

#### Backfill (`quartz_covid_backfill_asset`)

Enumerates every drop already sitting in the stash bucket within a date range and emits one asset event per drop, same shape as nrevss/nhsn's backfills, copying each into the lake first. Order matters more here than in most backfills: the smoothed signal's 7-day pooling only means anything if drops get processed chronologically, which is Airflow's typical but not guaranteed `.expand()` behavior (the standard caveat that applies to every backfill DAG in this repo).

### Validation

<!-- Not a template section, but worth keeping given the circumstances. -->

**Initial build (no real data yet)**:
1. A larger, hand-built synthetic CSV (`/tmp/quartz_synthetic.csv` during development, not checked in; `tests/data/sample/quartz/fakequartzdata.csv` is the smaller pre-existing fixture) with real zip codes from the live `crosswalk_20251017` crosswalk, a range of test volumes (some above `MIN_OBS`, some deliberately small), age edge cases (`<1`, `>85`, blank), and a roughly realistic positivity rate.
2. Every SQL step (`normalize_table.sql` through `insert_smoothed_signal_county.sql`) run directly against a real local Postgres with the real crosswalk tables, not just rendered and eyeballed. This caught real geo-splitting behavior (a zip spanning multiple counties, apportioned by population fraction) and matched the suppression/borrowing math against hand-computed expected values.
3. The full pipeline (`quartz_covid_asset_ingestion` -> `quartz_covid`) also run for real against the local Airflow/Postgres/MinIO stack, including versioning.
4. None of this touched real Quartz data or a true multi-day production cadence -- the multi-day smoothing/borrowing tests above used hand-seeded fake history rows, not output from repeated real runs.

**Real data, 2026-09-02**: got real credentials for the `quartz_default` connection and ran the pipeline against them for the first time. Two real bugs turned up, both fixed:

- **Stash-folder parsing.** `list_stash_drops` assumed every folder in the bucket matches `YYYY_MM_DD_HH_MM`, and crashed on the first one that didn't. The real bucket has ~200 legacy `YYYY_MM_DD`-only folders from an initial 2020-05-26..2020-12-09 bulk load (each one CSV covering a multi-week date range, not a single day) plus a stray `backdate/` folder. Since `list_stash_drops` sorts every folder up front, this broke live ingestion (`check_for_updates`) entirely, not just backfill. Fixed to skip non-matching folders with a logged warning; see `quartz_stash_client.py`'s module docstring. Every folder from 2020-12-10 onward, including today's, does match the expected shape. Replaying the 2020 legacy range files is still unimplemented and out of scope -- they don't map onto a single `time_value`/`report_ts_nominal` the way every other drop does.
- **BOM in the raw CSV.** Once ingestion worked, the first real `quartz_covid` pipeline run still failed, in the `pull_quartz_covid_from_s3` step. Quartz's export has a UTF-8 BOM in front of the first header field (`DeviceSerNum`); the shared `PostgresHookDelphi.write_csv_text_to_postgres` didn't strip it, so the table got created with a BOM'd first column name while the `ALTER COLUMN` statements (built from the clean names in `ALL_SOURCE_COLUMNS`) referenced the clean one and failed with `column "devicesernum" does not exist`. This is a bug in shared infrastructure, not anything quartz-specific -- any BOM'd CSV through this hook would hit it. Fixed in `postgres_hook_delphi.py`, with a regression test.

With both fixed, a clean run of `quartz_covid_asset_ingestion` -> `quartz_covid` went through end to end: all 17 tasks succeeded, and real signal rows landed in `quartz_covid_versioned.main_latest` (245 `num_tests` rows, `raw_pct_positive` correctly thinned down by `MIN_OBS`, no `smoothed_pct_positive` yet since there's no 7-day history on day one). This is the first time this pipeline has produced real output.

Still not exercised against real data: the county borrowing logic above, which needs several real days in a row before smoothing (and therefore borrowing) has anything to work with. Worth checking again once more daily drops have accumulated.

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

Default: one set per signal-kind x age-group combination (4 signal kinds x 7 age groups = 28 signals).

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

TBD.

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

Source name: `quartz_covid`

Signal names: `covid_ag_{num_tests,num_positive,raw_pct_positive,smoothed_pct_positive}[_age_{0_4,5_17,18_49,50_64,65plus,0_17}]` -- see `dags/delphi_quartz_covid/utils/constants.py::AGE_GROUPS`/`signal_name()`.
