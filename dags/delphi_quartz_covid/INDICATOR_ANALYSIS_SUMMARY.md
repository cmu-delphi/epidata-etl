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

**This pipeline has no live credential access and was built without any real data.** Quartz Corp privately delivers daily CSV exports of "Instrument" point-of-care SARS-CoV-2 antigen test results to Delphi. Historically this arrived via a private IMAP mailbox (`imap-tools`/`imaplib`, credentials in an external `delphi.operations.secrets` package not vendored anywhere); covidcast-indicators' currently-maintained `quartz_covidtest` package instead reads from a private S3 bucket. Either way, there is no way to run acquisition itself from this repo -- this DAG assumes raw daily CSVs are already staged by some external, non-Airflow process in a separate "stash" bucket/connection (`quartz_stash`, already present in `airflow_settings.yaml` before this work started) at `quartz-sars/{YYYY_MM_DD_HH_MM}/*.csv`.

**Two unrelated "Quartz" pipelines exist in Delphi's history** -- easy to conflate, so worth stating plainly:
1. A legacy **flu-only**, HHS-region, weekly pipeline in `delphi-epidata/src/acquisition/quartz/` feeding the private `quartz` MySQL table. Dead since 2020w15. A single metric (avg tests/device), no percent-positive, no age breakdown. **Not what this pipeline replicates.**
2. The **COVID-19 antigen-test** pipeline, a `covidcast-indicators` Python package (`quartz_covidtest`) producing the real `covid_ag_*` covidcast signals (percent-positive by age group, county/state/HRR/MSA/nation, 7-day smoothed). **This is what `quartz_covid` replicates.** (A parallel `flu_ag` variant existed in the same package family until its code was fully deleted in 2023; per the user's decision this pipeline does not attempt to reconstruct it -- see `dags/delphi_quartz_flu`, left as its pre-existing raw-ingest-only skeleton.)

Raw column schema (per covidcast-indicators' current test fixture):
```
DeviceSerNum,TestDate,Facility,City,State,Zip,PatientAge,Result1,Result2,OverallResult,
County,FacilityType,Assay,SCO1,SCO2,CLN,CSN,InstrType,StorageDate,ResultId,SarsTestNumber
```
This repo's `ALL_SOURCE_COLUMNS` also keeps `Result3`/`SCO3`/`TestNumber` (a 23rd/22nd/21st-ish column set predating this exact confirmed schema, from an earlier combo-assay era -- see "Historical `Result3` ambiguity" below); tolerating extra unused columns is harmless, so they're kept rather than trimmed.

**Only 5 raw fields are read by any transform code in either delphi-epidata or covidcast-indicators**: `DeviceSerNum` (device id), `TestDate`+`StorageDate` (receipt-date fix), `Zip` (geo), `PatientAge` (age bucket), `OverallResult` (positive/negative). Everything else (`Assay`, `County`, `FacilityType`, `SCO*`, `CLN`, `CSN`, `InstrType`, `ResultId`, `TestNumber`, `Result1`/`Result2`/`Result3`) is unused -- in particular, **`Assay` is never read anywhere**, so there is no existing logic to port for distinguishing single-assay vs. combo flu+COVID Instrument cards; if that distinction ever matters, it needs to be designed from scratch.

**Historical `Result3`/`SARSResult` ambiguity** (found in covidcast-indicators' git history, ~mid-2021, since reverted): for a period there was real documented uncertainty about whether `OverallResult` or a `Result3` field was the correct SARS-specific positivity signal on combo-assay cards. The version that survives to today always uses `OverallResult`. This pipeline does the same, but flag this if combo-assay data ever needs revisiting.

### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

Public (matches the live `covid_ag_*` covidcast signals). Privacy is instead handled via a minimum-sample-size suppression rule (`MIN_OBS`, see below) -- small cells are dropped entirely, not published with wide error bars.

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

`age_0_17` is a derived union of `age_0_4`+`age_5_17`, not a disjoint bucket -- matches upstream (a second, overlapping pass over the same rows). Missing-age rows get no age bucket but are still counted in `total`.

**Age binning** (ported from `pull.py`): `<1` -> 0.5, `>85` -> 100, otherwise parsed as a plain number; `age_years < 5 / [5,18) / [18,50) / [50,65) / >=65`.

**Jeffreys-corrected proportion** (ported from `data_tools.raw_positive_prop` -- note this is *not* the plain `100*x/n` written in some docs):
```
p = 100 * (positive + 0.5) / (tests + 1)
```
applied identically to both the raw and smoothed signals (smoothed just pools `tests`/`positive` over a window first).

We publish `num_tests`/`num_positive` themselves as signals too (upstream doesn't export these as covidcast signals directly, but does need them internally for smoothing) -- this repo's versioning system has no separate "sample_size" column, and publishing them: (a) gives consumers real visibility into the underlying sample size behind each percentage, and (b) is what lets the smoothed-signal computation read back trailing history without needing a bespoke side-channel (see "Order of processing" below).

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

Not currently published as its own signal, though `num_tests`/`num_positive` (above) let a consumer derive the same binomial standard error upstream computes (`se = 100*sqrt(p'(1-p')/n)`) themselves. Could be added as an explicit `covid_ag_raw_pct_positive_se[_age_*]` signal later if wanted.

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

- **Period covered per row**: one calendar day.
- **Cadence**: daily, per drop in the stash bucket.
- **Coverage start**: 2020-05-26 per upstream's `export_start_date` floor (not enforced here -- there's no historical stash data to bound against yet).
- **Revisions**: real, arrives via re-running smoothed/raw computation for a `time_value` whenever a later day's drop pools back over it -- but this pipeline's own bitemporal versioning tracks `report_ts_nominal` as the *receipt* date (when the stash drop landed), not any Quartz-internal "issue" concept.

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

**Implemented**: `nation`, `hhs`, `state`, `county` -- zip-level raw data mapped via this repo's *existing* crosswalk system (`dags/common/pipeline/operators/geomap_operator.run_geomap`, `rate_like=False` i.e. population-weighted sums of counts, zero-filled for missing geos), reusing the already-registered `CROSSWALK_VERSION = 20251017` (no new crosswalk work needed -- confirmed directly against the live crosswalk table that `zip` is already a registered `from_code` with pairs to every target geo used here, and beyond).

**Not implemented (documented, not forgotten)**:
- **msa/hrr**: the crosswalk already has `zip -> msa` and `zip -> hrr` pairs (confirmed directly), so extending `GEO_LEVELS` to include them is mechanical *except* for the parent-state lookup used by smoothing's borrowing step (see below) -- `insert_smoothed_signal_county.sql`'s `parent_state` CTE would need generalizing from "county" to "msa"/"hrr" (same query shape, different `to_type` in the crosswalk join). Left out of this pass to bound scope.
- **Megacounties**: upstream collapses counties below `MIN_OBS/2` (smoothed) or `MIN_OBS` (raw) into a synthetic per-state "rest of county" fips (`SS000`) before suppression, so very small counties still contribute *something* instead of just vanishing. Not implemented here -- small counties are simply suppressed (no row at all) rather than merged. A real behavioral gap versus upstream, not just a missing nice-to-have.
- **Zip -> HRR population weighting**: upstream's `GeoMapper` does *not* population-weight the zip->HRR mapping specifically (every other zip mapping used here is weighted). Since msa/hrr aren't implemented yet anyway, this doesn't currently matter, but note it before adding HRR: this repo's `run_geomap` doesn't have an "unweighted" mode, so HRR would need either a dedicated code path or a documented, deliberate deviation.

### Privacy and censoring

<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

`MIN_OBS = 50` (ported verbatim from `quartz_covidtest/constants.py`): a cell (raw or smoothed, any geo/age) with fewer than 50 pooled tests is not published at all -- no row is inserted, not a null/zero placeholder. Applies identically before and after temporal pooling/geographic borrowing.

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
Implementation-wise, smoothing goes through the shared macro — see docs/SMOOTHING.md.
-->

7-day trailing sum of `num_tests`/`num_positive` (not of the percentage itself), then the same Jeffreys formula -- ported from `data_tools.smoothed_positive_prop`. **Not implemented via this repo's shared `smooth_long_table.sql` macro** -- that macro averages a single already-computed value column over a scaffolded date range; this needs to sum *two* raw count columns together before re-deriving a ratio, and (for county) blend in a parent geo's pooled sums first, which didn't fit that macro's shape without contorting it. Implemented as dedicated SQL instead (`insert_smoothed_signal.sql` / `insert_smoothed_signal_county.sql`).

**Geographic borrowing** (county only, ported from `data_tools._geographical_pooling` + `geo_maps.add_parent_state`): when a county's own 7-day-pooled test count is below `MIN_OBS`, blend in a fraction of its parent state's pooled counts. The parent state is whichever state receives the largest population share of that county's own zips (computed directly from the zip crosswalk, not a separate fips->state table). The borrow fraction is **capped by the county's own pooled test count**, not by the shortfall to `MIN_OBS` -- i.e. `borrow_tests = min(max(MIN_OBS - own_tests, 0), own_tests)`, `borrow_prop = borrow_tests / parent_tests`. This is exactly what upstream does (the cap looked surprising to me when first reading the ported code -- verified directly against covidcast-indicators' actual formula, not a guess), and means a very small county cannot necessarily reach `MIN_OBS` through borrowing alone. **This is the single most intricate piece of this port and the one with the least real-data exercise -- top candidate for review once real data exists.**

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

#### Asset pipeline (`quartz_covid_asset_ingestion`) -- structurally different from every other source in this repo

There is no fetch to perform: `check_for_updates` polls the `quartz_stash` bucket for a drop folder (`quartz-sars/{YYYY_MM_DD_HH_MM}/`) newer than the last one we've already copied, then `pull_from_stash` re-homes that single CSV into our own managed lake (`load_from_s3_to_s3`, a new generic helper in `dags/common/asset/utils/data_loading.py`) under our own naming convention -- from that point on it's an ordinary `S3FileMetadata`-tracked asset. The drop folder's own timestamp (not copy time) becomes both the lake file's `source_date` folder and its embedded delphi_ts, so `report_ts_nominal` downstream is the drop's real receipt time.

#### Pipeline (`quartz_covid`)

1. **Pull** (existing `S3ToPostgresOperator` step, kept from the pre-existing skeleton): raw CSV into a staging table, typed per `ALL_SOURCE_COLUMNS`.
2. **Normalize** (`normalize_table.sql`): clean `zip5` (strip ZIP+4), bin `age_years`, compute `is_positive`/`is_valid_test`, and the receipt-date fix (drop rows where `StorageDate < TestDate`; use `StorageDate` instead of `TestDate` when it's >90 days later).
3. **Aggregate by zip** (`aggregate_by_zip.sql`): one row per `(zip5, time_value)` with `num_tests_{age}`/`num_positive_{age}` for all 7 age groups (14 columns).
4. **Geomap** (`geomap_all_levels`, one `run_geomap` call per geo level covering all 14 count columns at once): zip -> nation/hhs/state/county.
5. **Insert signals** (`insert_all_signals`): per `(geo_res, age_label)`, insert `num_tests`/`num_positive`/`raw_pct_positive` (`insert_raw_signal.sql`), then -- if the versioned table already exists (see below) -- the smoothed signal (`insert_smoothed_signal.sql`, or `insert_smoothed_signal_county.sql` for county).
6. **Version** (`make_versioning_tasks`).
7. **Cleanup**: drop temp staging tables.

**Why the smoothed signal reads from the versioned table mid-pipeline (a pattern not used elsewhere in this repo)**: quartz data arrives one day at a time, but smoothing needs a trailing 7-day window. Unlike flusurv/rvdss (which resubmit a full snapshot every run, letting the versioning system's own diffing handle everything), there's no "give me the last 6 days" re-fetch available here -- the stash only ever has *today's* drop. So `insert_smoothed_signal*.sql` unions **today's freshly-aggregated counts** (from this run's own staging table) with **the previous 6 days' counts read back from `{pipeline}_versioned.main_latest`** (where they were stored as `num_tests`/`num_positive` signals by prior runs), sums both over a 7-day trailing window, then applies Jeffreys. On a brand-new install the versioned table doesn't exist yet on the very first run (it gets created by *this same* run's own `make_versioning_tasks` step, later) -- `insert_all_signals` checks for that and simply skips smoothed signals for that first day, which is also factually correct (there's no real 7-day window yet). **This read-from-versioned-table pattern is genuinely novel for this codebase and deserves careful review**, though it was validated mechanically (see "Validation" below).

#### Backfill (`quartz_covid_backfill_asset`)

Enumerates every drop already sitting in the stash bucket within a date range and emits one asset event per drop (same shape as nrevss/nhsn's backfills), copying each into the lake first. Order matters more here than in most backfills: the smoothed signal's 7-day pooling only means anything if drops are processed chronologically, which is Airflow's typical (but not guaranteed, per the standard caveat in every backfill DAG in this repo) `.expand()` behavior.

### Validation

<!--
Not a template section, but worth calling out explicitly given the circumstances.
-->

**No real Quartz data was available to validate this against.** Instead:
1. A larger, hand-built synthetic CSV (`/tmp/quartz_synthetic.csv` while developing this -- not checked in; see `tests/data/sample/quartz/fakequartzdata.csv` for the smaller pre-existing fixture) was constructed with real zip codes (confirmed present in the live `crosswalk_20251017` crosswalk), a range of test volumes (some `>= MIN_OBS`, some deliberately small), age edge cases (`<1`, `>85`, blank), and a realistic-ish positivity rate.
2. Every SQL step (`normalize_table.sql` through `insert_smoothed_signal_county.sql`) was executed directly against a real local Postgres with the real, already-built `crosswalk_20251017` crosswalk tables -- not just rendered and eyeballed. This caught real geo-splitting behavior (a zip spanning multiple counties, apportioned by population fraction) and confirmed the suppression/borrowing math against hand-computed expected values.
3. The full pipeline (`quartz_covid_asset_ingestion` -> `quartz_covid`) was also run for real against the local Airflow/Postgres/MinIO stack, including versioning.
4. **None of this used real Quartz data or exercised a true multi-day production cadence** (the multi-day smoothing/borrowing tests above used hand-seeded fake history rows, not data produced by repeated real pipeline runs). Re-validate against real data as soon as credentials/access exist -- particularly the borrowing logic flagged above.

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
