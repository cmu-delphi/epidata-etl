# Design choices for Quartz (Quartz Instrument Antigen Tests, COVID + Flu)

The indicator is called **Quartz**; the vendor is Quartz.
The code, Postgres schemas, and DAG ids use `quartz` (migration 0014 moved the schemas).
Some names still use the vendor name, see [Vendor name leftovers](#vendor-name-leftovers): the lake S3 prefix `quartz/`, the stash connection id `quartz_default`, its `QUARTZ_STASH_S3_BUCKET` fallback, and the stash prefixes `quartz-sars/` and `quartz-flu/`.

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

Quartz sends Delphi daily CSV exports of "Instrument" point-of-care antigen test results -- both a SARS-CoV-2 assay and a flu assay, delivered the same way: same S3 bucket, byte-identical raw CSV schema, distinguished only by S3 prefix and the `Assay` column's value ("Sars" vs "Flu"). This used to arrive over a private IMAP mailbox; covidcast-indicators' current `quartz_covidtest` package reads from a private S3 bucket instead, and that's what this pipeline follows for the covid side. Acquisition itself still happens outside this repo: some external, non-Airflow process drops raw daily CSVs into a "stash" bucket, one prefix per assay (`quartz-sars/{YYYY_MM_DD_HH_MM}/*.csv` for covid, `quartz-flu/{YYYY_MM_DD_HH_MM}/*.csv` for flu), and this DAG just watches for new drops. The connection for that bucket is `quartz_default`, shared by both assays.

We got real credentials on 2026-09-02 and have since run the full pipeline against real data for both assays -- see Validation below for what that turned up.

Both assays are ingested by their own asset/backfill DAGs (so each can be paused/scheduled independently) but land in one shared `quartz`/`quartz_versioned` Postgres schema via a single `quartz` pipeline DAG, which dispatches internally by which assay produced the triggering event -- see "Order of processing" below. This mirrors `delphi_claims_data`'s inpatient/outpatient split (same shape: one raw schema, two independently-schedulable sources, one shared transform), which is a closer fit here than nssp/pophive's older convention of duplicating the whole transform DAG per source, since covid and flu share a schema and transform completely.

**Two unrelated "Quartz" pipelines exist in Delphi's history**, easy to mix up:
1. A legacy **flu-only**, HHS-region, weekly pipeline in `delphi-epidata/src/acquisition/quartz/` feeding the private `quartz` MySQL table. Dead since 2020w15. One metric (avg tests/device), no percent-positive, no age breakdown. Not what this pipeline replicates.
2. The **COVID-19 antigen-test** pipeline, a `covidcast-indicators` Python package (`quartz_covidtest`) producing the real `covid_ag_*` covidcast signals (percent-positive by age group, county/state/HRR/MSA/nation, 7-day smoothed). This is what the covid side of this pipeline replicates. A parallel `flu_ag` variant, [covidcast-indicators PR #181](https://github.com/cmu-delphi/covidcast-indicators/pull/181) ("pipeline for Quartz flu test"), was never merged and its code was deleted from that repo in 2023 -- it's a stale, ~2020-2021-era draft whose acquisition mechanism (IMAP email, `.xlsx` attachments, no `PatientAge` column) doesn't apply here. We used it only to confirm the intended shape (percent-positive by geography, `MIN_OBS=50`/`POOL_DAYS=7`/the borrowing formula, all identical to what's already built for covid), not as code to port -- see "Flu-specific decisions" throughout this doc and the Validation section for what we built instead.

Raw column schema (per covidcast-indicators' current test fixture, and confirmed directly against a real `quartz-flu` drop -- byte-identical header):
```
DeviceSerNum,TestDate,Facility,City,State,Zip,PatientAge,Result1,Result2,OverallResult,
County,FacilityType,Assay,SCO1,SCO2,CLN,CSN,InstrType,StorageDate,ResultId,SarsTestNumber
```
This repo's `ALL_SOURCE_COLUMNS` also keeps `Result3`/`SCO3`/`TestNumber` (an older, slightly wider column set from a combo-assay era -- see "Historical `Result3` ambiguity" below). Extra unused columns are harmless, so they stay rather than getting trimmed.

Only 5 raw fields get read by any transform code, in either delphi-epidata or covidcast-indicators: `DeviceSerNum` (device id), `TestDate`+`StorageDate` (receipt-date fix), `Zip` (geo), `PatientAge` (age bucket), `OverallResult` (positive/negative). Everything else (`Assay`, `County`, `FacilityType`, `SCO*`, `CLN`, `CSN`, `InstrType`, `ResultId`, `TestNumber`, `Result1`/`Result2`/`Result3`) goes unused. In particular `Assay` is never read by the transform itself -- it only matters for routing (which S3 prefix a drop came from already tells us which assay it is; see "Order of processing"), not for row-level logic.

**Historical `Result3`/`SARSResult` ambiguity**: covidcast-indicators' git history shows a period (~mid-2021, since reverted) of real uncertainty over whether `OverallResult` or a `Result3` field was the correct SARS-specific positivity signal on combo-assay cards. The version that survives today always uses `OverallResult`, and this pipeline does the same -- flag this if combo-assay data ever needs revisiting.

### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

Public, matching the live `covid_ag_*` covidcast signals (flu's `flu_ag_*` signals follow the same rule). Privacy is handled via a minimum-sample-size suppression rule (`MIN_OBS`, below) instead of DP: small cells get dropped entirely rather than published with wide error bars.

### Values

<!--
What columns are available (names, meaning, data types)?
Which do we want to mirror, and back up but not mirror?
What are the units of the raw data?
Which units to we want to keep vs transform (e.g. percents to proportions)?
-->

Per `(geo_type, geo_value, age_group, time_value)`, identical shape for both assays (`{prefix}` is `covid_ag` or `flu_ag`). `age_group` is a real column in the long/versioned table -- `total, age_0_4, age_5_17, age_18_49, age_50_64, age_65plus, age_0_17` -- not a signal-name suffix, matching pophive/nickel's shape rather than `{signal}_age_{group}` string encoding:

| Signal | Meaning |
| --- | --- |
| `{prefix}_num_tests` | Total valid test records (any non-blank `OverallResult`, including "invalid" -- matches upstream's `.count()` semantics) |
| `{prefix}_num_positive` | Test records with `OverallResult == "positive"` |
| `{prefix}_raw_pct_positive` | Jeffreys-corrected same-day percent positive |
| `{prefix}_smoothed_pct_positive` | 7-day-pooled percent positive (no parent-geo borrowing) |

`age_0_17` is a derived union of `age_0_4`+`age_5_17`, not a disjoint bucket -- matches upstream, which does a second overlapping pass over the same rows. Missing-age rows get no age bucket but still count toward `total`.

**Age binning** (ported from `pull.py`): `<1` -> 0.5, `>85` -> 100, otherwise parsed as a plain number; buckets are `age_years < 5 / [5,18) / [18,50) / [50,65) / >=65`. Confirmed directly that flu's real `PatientAge` field is populated the same way as covid's -- [PR #181](https://github.com/cmu-delphi/covidcast-indicators/pull/181)'s flu prototype had no age breakdown at all, because its raw schema (IMAP-email era) had no `PatientAge` column; the modern S3 feed does, for both assays, so flu gets the same age-stratified signals as covid.

**Jeffreys-corrected proportion** (ported from `data_tools.raw_positive_prop` -- not the plain `100*x/n` some docs describe):
```
p = 100 * (positive + 0.5) / (tests + 1)
```
Same formula for both raw and smoothed signals; smoothed just pools `tests`/`positive` over a window first.

We publish `num_tests`/`num_positive` themselves as signals too, even though upstream doesn't export these as covidcast signals directly (it only needs them internally for smoothing). This repo's versioning system has no separate "sample_size" column, so publishing them gives consumers real visibility into the sample size behind each percentage, and lets the smoothed-signal computation read back trailing history without a bespoke side-channel (see "Order of processing" below).

**Not built (yet)**: [PR #181](https://github.com/cmu-delphi/covidcast-indicators/pull/181)'s flu prototype also computed a `test_per_device` signal (tests per unique device, both raw and smoothed) -- essentially the old dead legacy MySQL-era metric, reincarnated. A real, clean future addition, but out of scope for this pass since it isn't part of what covid already has.

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

Not published as its own signal, though `num_tests`/`num_positive` let a consumer derive the same binomial standard error upstream computes (`se = 100*sqrt(p'(1-p')/n)`) themselves. Could add an explicit `{prefix}_raw_pct_positive_se` signal later if it's wanted.

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

- **Period covered per row**: one calendar day.
- **Cadence**: daily, per drop in the stash bucket, per assay.
- **Coverage start**: nominally 2020-05-26 for covid / 2020-05-08 for flu, per upstream's `export_start_date`/`pull_start_date` floor and each assay's real bucket's earliest folder. Not enforced in code, and not actually reachable yet either: both assays' buckets have the same shape -- everything before ~2020-12-10 is in a legacy range-file format `list_stash_drops` currently skips (see Validation), so this pipeline's real effective coverage start today is 2020-12-10 for both.
- **Revisions**: real ones happen whenever a later day's drop pools back over an earlier `time_value` during smoothing. This pipeline's bitemporal versioning tracks `report_ts_nominal` as the *receipt* date (when the stash drop landed), not any Quartz-internal "issue" concept.

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

**Implemented**: `nation`, `hhs`, `state`, `county`, `hrr`, `msa` -- zip-level raw data mapped through this repo's existing crosswalk system (`dags/common/pipeline/operators/geomap_operator.run_geomap`, `rate_like=False`, i.e. population-weighted sums of counts, zero-filled for missing geos), reusing the already-registered `CROSSWALK_VERSION = 20251017`. No new crosswalk work was needed -- `zip` is already a registered `from_code` with pairs to every target geo used here, and more. Both assays use the same set: [PR #181](https://github.com/cmu-delphi/covidcast-indicators/pull/181)'s flu prototype instead used `state`/`hrr`/`msa` only (no county/nation/hhs), citing ~2020-era sample-size concerns for flu specifically, but real 2026 flu volume looks comparable to or higher than covid's (one real day: 1112 rows for flu vs 300 for covid), so we start flu with the same full set covid uses and let real-data validation tell us if county needs dropping.

No geo level borrows from a parent state (removed 2026-10-08; see the entry at the end of this file). Legacy borrowed for county, hrr and msa.

**Known deviation from upstream -- zip -> HRR population weighting**: upstream's `GeoMapper` does *not* population-weight the zip->HRR mapping specifically, unlike every other zip mapping used here (msa is unaffected -- only hrr has this quirk). `run_geomap` has no "unweighted" mode, so our `hrr` signal is population-weighted where upstream's isn't. Accepted as a deliberate, documented deviation rather than blocking on a dedicated unweighted code path (none exists anywhere in this repo's geomap tooling); revisit if real-data comparison against upstream's HRR numbers shows this matters in practice.

**Not implemented (documented, not forgotten)**:
- **Megacounties**: upstream collapses counties below `MIN_OBS/2` (smoothed) or `MIN_OBS` (raw) into a synthetic per-state "rest of county" fips (`SS000`) before suppression, so very small counties still contribute something instead of vanishing. Not implemented here -- small counties just get suppressed outright. A real behavioral gap versus upstream, not just a missing nice-to-have.

### Privacy and censoring

<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

`MIN_OBS = 50`, ported verbatim from `quartz_covidtest/constants.py` and independently confirmed as the intended value for flu too (same constant in [PR #181](https://github.com/cmu-delphi/covidcast-indicators/pull/181)'s prototype): a cell (raw or smoothed, any geo/age, either assay) with fewer than 50 pooled tests doesn't get published at all -- no row, not a null or zero placeholder. Applies the same way before and after temporal pooling/geographic borrowing.

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
Implementation-wise, smoothing goes through the shared macro — see docs/SMOOTHING.md.
-->

7-day trailing sum of `num_tests`/`num_positive` (not of the percentage itself), then the same Jeffreys formula -- ported from `data_tools.smoothed_positive_prop`, same `POOL_DAYS=7` independently confirmed by [PR #181](https://github.com/cmu-delphi/covidcast-indicators/pull/181)'s flu prototype. Not implemented via this repo's shared `smooth_long_table.sql` macro: that macro averages a single already-computed value column over a scaffolded date range, but this needs to sum two raw count columns before re-deriving a ratio, and for county blend in a parent geo's pooled sums first. That didn't fit the macro's shape without contorting it, so it's dedicated SQL instead (`insert_smoothed_signal.sql` / `insert_smoothed_signal_county.sql`), shared by both assays.

**Geographic borrowing (removed 2026-10-08)** -- this paragraph describes the county borrowing this port had until then ( ported from `data_tools._geographical_pooling` + `geo_maps.add_parent_state`; the exact same formula also appears in [PR #181](https://github.com/cmu-delphi/covidcast-indicators/pull/181)'s `data_tools.py`, independent confirmation it's the right design for flu too): when a county's own 7-day-pooled test count is below `MIN_OBS`, blend in a fraction of its parent state's pooled counts. Computed independently per `age_group` -- a county's "total" borrow_prop has nothing to do with its "age_0_4" borrow_prop, since each age group's own pooled test count can cross the `MIN_OBS` threshold at a different point. The parent state is whichever state gets the largest population share of that county's own zips, computed directly from the zip crosswalk rather than a separate fips->state table. The borrow fraction is capped by the county's own pooled test count, not by the shortfall to `MIN_OBS`: `borrow_tests = min(max(MIN_OBS - own_tests, 0), own_tests)`, `borrow_prop = borrow_tests / parent_tests`. That's exactly what upstream does -- double-checked against covidcast-indicators' actual formula since the cap isn't obvious on first read -- and it means a very small county can't necessarily reach `MIN_OBS` through borrowing alone. Still the most intricate piece of this port, and as of one real day of covid data (see Validation), still the least exercised against anything real for either assay: smoothing needs a 7-day window before borrowing even kicks in, so this needs more days of real drops before it's actually been tested.

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

#### Asset pipelines (`quartz_covid_asset_ingestion`, `quartz_flu_asset_ingestion`) -- structurally different from every other source in this repo

There's no fetch to perform: `check_for_updates` polls the `quartz_default` connection's bucket for a drop folder under that assay's own prefix (`quartz-sars/{YYYY_MM_DD_HH_MM}/` for covid, `quartz-flu/{YYYY_MM_DD_HH_MM}/` for flu) newer than the last one already copied, then `pull_from_stash` re-homes that single CSV into our own managed lake (`load_from_s3_to_s3`, a generic helper in `dags/common/asset/utils/data_loading.py`) under our own naming convention. From there it's an ordinary `S3FileMetadata`-tracked asset. The drop folder's own timestamp, not copy time, becomes both the lake file's `source_date` folder and its embedded delphi_ts, so `report_ts_nominal` downstream is the drop's real receipt time.

Both assays get their own dag_id (`make_quartz_asset`, one call per `constants.SOURCES` entry -- mirrors `delphi_claims_data.claims_asset.make_claims_asset`), so either can be paused/scheduled independently, but both write lake files under the same shared `quartz/` lake prefix, tagged with a `lake_prefix` filename token ("covid"/"flu") that the downstream pipeline reads back to tell them apart (below). Both feed the same `CONST.ASSET`.

#### Pipeline (`quartz`, one dag_id for both assays)

1. **Resolve config**: `resolve_pipeline_config` reads the triggering asset event's filename, recovers which assay produced it from the `metadata` field `S3FileMetadata.from_s3_filename` parses out (the `lake_prefix` token above -- same dispatch mechanism `nssp_pipeline.py`'s `table_prefix` lookup and the pophive multi-source prototype use), and looks up that assay's `signal_prefix`/table-name components from `constants.SOURCES_BY_LAKE_PREFIX`.
2. **Pull** (existing `S3ToPostgresOperator` step, kept from the pre-existing skeleton): raw CSV into a staging table, typed per `ALL_SOURCE_COLUMNS` (shared by both assays -- identical schema).
3. **Normalize** (`normalize_table.sql`): clean `zip5` (strip ZIP+4), bin `age_years`, compute `is_positive`/`is_valid_test`, and the receipt-date fix (drop rows where `StorageDate < TestDate`; use `StorageDate` instead of `TestDate` when it's >90 days later).
4. **Aggregate by zip** (`aggregate_by_zip.sql`): one row per `(zip5, time_value, age_group)` with `num_tests`/`num_positive` -- `age_group` is a real row dimension (a `UNION ALL` block per entry in `AGE_GROUPS`), not a wide-column suffix.
5. **Geomap** (`geomap_all_levels`, one `run_geomap` call per geo level covering both count columns, grouped by `time_value` *and* `age_group`): zip -> nation/hhs/state/county.
6. **Insert signals** (`insert_all_signals`, takes `signal_prefix` so the same task produces `covid_ag_*` or `flu_ag_*` depending on which assay triggered this run): per `geo_res` (one call now covers every age group at once via `GROUP BY`/`PARTITION BY age_group` inside the SQL, rather than 7 separate Python-looped executions), insert `num_tests`/`num_positive`/`raw_pct_positive` (`insert_raw_signal.sql`), then -- if the versioned table already exists -- the smoothed signal (`insert_smoothed_signal.sql`, every geo level).
7. **Version** (`make_versioning_tasks`) -- both assays version into the same `quartz`/`quartz_versioned` schema; signals are distinguished by the `signal` text column (`covid_ag_*` vs `flu_ag_*`) *and* the `age_group` column, matching pophive/nickel's shape rather than baking age into the signal name.
8. **Cleanup**: drop temp staging tables.

**Why the smoothed signal reads from the versioned table mid-pipeline** (a pattern not used elsewhere in this repo): Quartz data arrives one day at a time, but smoothing needs a trailing 7-day window. Unlike flusurv/rvdss, which resubmit a full snapshot every run and let the versioning system's own diffing handle everything, there's no "give me the last 6 days" re-fetch here -- the stash only ever has today's drop. So `insert_smoothed_signal*.sql` unions today's freshly-aggregated counts (from this run's own staging table) with the previous 6 days' counts read back from `quartz_versioned.main`'s own open rows (`is_deleted IS FALSE AND report_ts_nominal_end IS NULL`, stored there as `num_tests`/`num_positive` by prior runs), sums both over a 7-day window, then applies Jeffreys. On a brand-new install the versioned table doesn't exist yet on the very first run -- it gets created by that same run's own `make_versioning_tasks` step, later -- so `insert_all_signals` checks for that and just skips smoothed signals for that first day, which is also the factually correct thing to do (there's no real 7-day window yet). This read-from-versioned-table pattern is new for this codebase and deserves a careful look; see "Review finding, 2026-09-04" below for what that look turned up, and Validation for how it's been checked so far.

**Review finding, 2026-09-04: staleness/ordering risk in the versioned-table read, and quartz's actual data volume**

A code review raised three questions about the pattern above: could the read go against `main`'s own "latest" subset instead of the `main_latest` matview, could a concurrent writer or a stale matview cause problems, and how big is this data anyway (zip-level input -- could size make it slow). All three turned out to matter.

Matview staleness is real, not hypothetical. `main_latest` is defined (`initialize.sql`) as exactly `SELECT ... FROM main WHERE is_deleted IS FALSE AND report_ts_nominal_end IS NULL` -- a snapshot, refreshed by a separate `refresh_latest_task` (`REFRESH MATERIALIZED VIEW`, no `CONCURRENTLY`, so it also takes an exclusive lock for its duration). Inside `make_versioning_tasks`, that refresh and the queue's own `dequeue_run` task are declared as siblings of `versioning_ingest`, not sequenced against each other (`versioning_ingest >> [_refresh_latest, _dequeue, _rebuild]`), so a later run can be dequeued and start before an earlier run's refresh has actually landed. Switched `insert_smoothed_signal.sql`/`insert_smoothed_signal_county.sql` to read `main`'s own open rows directly instead -- that's literally `main_latest`'s own definition, is transactionally current the instant a prior run commits (no separate refresh step to lag behind), and is already covered by an unconditional partial index (`{table}_open_versions_idx ON (primary keys) WHERE report_ts_nominal_end IS NULL`) that exists even during a backfill's fast-ingest mode, before the rest of the table's indexes get rebuilt. Also switched `insert_all_signals`'s brand-new-install check from `to_regclass('main_latest')` to `to_regclass('main')`, since that's what the read now actually depends on.

A second, deeper gap is not fixed yet. Reading `main` directly removes the refresh-lag component, but not the more basic one: `wait_for_queue_ordering` (the FIFO sensor meant to serialize backfill runs) only gates `versioning_setup`/`versioning_ingest` -- it sits *after* `signals_inserted` in quartz's own task graph, so the smoothed-signal read isn't ordered against the queue at all. In a backfill, `create_asset_events` fires new asset events roughly every 10-15s while a full pipeline run (through versioning) takes tens of seconds, so multiple days' runs genuinely overlap -- this session watched 9 concurrent `quartz` pipeline DagRuns at once during the backfill validating this indicator. A day's smoothed value can be computed against a `main` that's missing a strictly-earlier day's contribution if that earlier run hasn't committed yet, and because `insert_smoothed_signal*.sql` inserts with `ON CONFLICT DO NOTHING`, a value computed on an incomplete window never gets revisited -- wrong once means wrong for good on that row. Fixing this properly means exposing `wait_for_queue_ordering` as its own key out of `make_versioning_tasks` (today it's bundled inside "before"/"after", only usable in front of `versioning_setup`) so quartz can chain it in front of `signals_inserted` too. That's a signature change to shared infrastructure used by 9 other pipelines, so it's flagged here rather than made unilaterally. Only `*_smoothed_pct_positive` is exposed to this -- `num_tests`/`num_positive`/`raw_pct_positive` come straight from each run's own staging table and never touch `main`.

Data volume is not a performance concern at quartz's actual scale. Real single-day drops are ~300 rows (covid) / ~1100 rows (flu) at zip level (see Validation). That fans out through geomapping to 4 geo levels x 7 age groups x 4 signals per assay, but `MIN_OBS=50` gates most of the finer county x age-group combinations out entirely, so the versioned table's real row count lands well below the raw fan-out ceiling. For scale, this repo's other `_versioned.main` tables currently hold 202K (nhsn) to 23M (nickel) rows; quartz's realistic volume sits at the low end of that range, nowhere near nickel's. The read itself is also filtered to one geo level and a ~7-day window on indexed columns, so it isn't a full-table scan regardless of overall size. The one volume-independent cost is `refresh_latest_task`'s `REFRESH MATERIALIZED VIEW`, which rebuilds the whole matview from scratch every single run (no incremental refresh) and holds an exclusive lock while doing it -- that cost grows with total accumulated history regardless of how much quartz data exists, which is a second, independent reason (beyond correctness) to read `main` directly for anything that needs current data inside the same pipeline run.

#### Backfill (`quartz_covid_backfill_asset`, `quartz_flu_backfill_asset`)

One dag_id per assay (`make_quartz_backfill_asset`, mirroring `quartz_asset.py`'s factory). Each enumerates every drop already sitting in that assay's stash bucket prefix within a date range and emits one asset event per drop, same shape as nrevss/nhsn's backfills, copying each into the lake first. Order matters more here than in most backfills: the smoothed signal's 7-day pooling only means anything if drops get processed chronologically, which is Airflow's typical but not guaranteed `.expand()` behavior (the standard caveat that applies to every backfill DAG in this repo).

### Validation

<!-- Not a template section, but worth keeping given the circumstances. -->

**Initial build (no real data yet)**:
1. A larger, hand-built synthetic CSV (`/tmp/quartz_synthetic.csv` during development, not checked in; `tests/data/sample/quartz/fakequartzdata.csv` is the smaller pre-existing fixture) with real zip codes from the live `crosswalk_20251017` crosswalk, a range of test volumes (some above `MIN_OBS`, some deliberately small), age edge cases (`<1`, `>85`, blank), and a roughly realistic positivity rate.
2. Every SQL step (`normalize_table.sql` through `insert_smoothed_signal_county.sql`) run directly against a real local Postgres with the real crosswalk tables, not just rendered and eyeballed. This caught real geo-splitting behavior (a zip spanning multiple counties, apportioned by population fraction) and matched the suppression/borrowing math against hand-computed expected values.
3. The full covid pipeline also run for real against the local Airflow/Postgres/MinIO stack, including versioning.
4. None of this touched real Quartz data or a true multi-day production cadence -- the multi-day smoothing/borrowing tests above used hand-seeded fake history rows, not output from repeated real runs.

**Real data, 2026-09-02, covid**: got real credentials for the `quartz_default` connection and ran the pipeline against them for the first time. Two real bugs turned up, both fixed:

- **Stash-folder parsing.** `list_stash_drops` assumed every folder in the bucket matches `YYYY_MM_DD_HH_MM`, and crashed on the first one that didn't. The real bucket has ~200 legacy `YYYY_MM_DD`-only folders from an initial 2020-05-26..2020-12-09 bulk load (each one CSV covering a multi-week date range, not a single day) plus a stray `backdate/` folder. Since `list_stash_drops` sorts every folder up front, this broke live ingestion (`check_for_updates`) entirely, not just backfill. Fixed to skip non-matching folders with a logged warning; see `quartz_stash_client.py`'s module docstring. Every folder from 2020-12-10 onward, including today's, does match the expected shape. Replaying the 2020 legacy range files is still unimplemented and out of scope -- they don't map onto a single `time_value`/`report_ts_nominal` the way every other drop does.
- **BOM in the raw CSV.** Once ingestion worked, the first real pipeline run still failed, in the pull-from-S3 step. Quartz's export has a UTF-8 BOM in front of the first header field (`DeviceSerNum`); the shared `PostgresHookDelphi.write_csv_text_to_postgres` didn't strip it, so the table got created with a BOM'd first column name while the `ALTER COLUMN` statements (built from the clean names in `ALL_SOURCE_COLUMNS`) referenced the clean one and failed with `column "devicesernum" does not exist`. This is a bug in shared infrastructure, not anything quartz-specific -- any BOM'd CSV through this hook would hit it. Fixed in `postgres_hook_delphi.py`, with a regression test.

With both fixed, a clean run went through end to end: all 17 tasks succeeded, and real signal rows landed in `quartz_covid_versioned.main_latest` (245 `num_tests` rows, `raw_pct_positive` correctly thinned down by `MIN_OBS`, no `smoothed_pct_positive` yet since there's no 7-day history on day one). This was the first time this pipeline produced real output.

**2026-09-02, consolidating covid + flu**: while pulling in [PR #181](https://github.com/cmu-delphi/covidcast-indicators/pull/181) as a reference for a flu pipeline, checked the real bucket directly for a `quartz-flu` prefix rather than assuming the PR's IMAP-email mechanism still applied. It's there, in the same bucket, same shape as `quartz-sars` (178 legacy date-only folders, then modern `YYYY_MM_DD_HH_MM` folders from 2020-12-10 through today, a `backdate/` folder, and a `quartz-historical-raw/` folder holding the original bulk-load `.xlsx` files -- the same files PR #181's `read_historical_data()` expected at `/common/quartz-historical-raw`, now living in S3 instead). Pulled and inspected a real drop directly (the `quartz-flu/2026_09_02_09_43/` drop, 1112 rows): header byte-identical to covid's `ALL_SOURCE_COLUMNS`, `Assay=Flu`, `PatientAge` populated. Given that, consolidated `dags/delphi_quartz_covid` and `dags/delphi_quartz_flu` (previously a 96-line raw-ingest-only skeleton, not on the asset/versioning framework) into this single `dags/delphi_quartz` package -- see "Order of processing" above for the resulting architecture. The covid schema was renamed (`quartz_covid` -> `quartz`, `quartz_covid_versioned` -> `quartz_versioned`) to carry forward the real signal rows validated above rather than losing them; `quartz_covid_asset_ingestion`/`quartz_covid_backfill_asset`'s dag_ids were preserved exactly, so only the (2-run-old) pipeline dag_id's history was orphaned by the rename.

**Real data, 2026-09-04, 46-day backfill (2026-07-20 to 2026-09-03), full parity check**: ran a real 46-day backfill for both assays (92 drops total) specifically to stress-test the smoothing/borrowing/versioning-read logic against genuine multi-day data (flu's own real-data validation folds into this same pass), then re-ran the parity notebook's 4 checks against the result. All 4 turned up real mismatches (Check 1: 53, Check 2: 144, Check 3: 53, Check 4: 97), traced to two distinct bugs -- both only surfaced now because this is the first real multi-week dataset, and real drops carry backdated stragglers far outside what a single-day validation can exercise (one drop alone spanned `time_value` from 2026-05-21 to 2026-07-30 -- two months inside one delivery).

- **Smoothing window counts rows, not days** (Checks 2 & 4) -- **fixed**. `insert_smoothed_signal.sql`/`insert_smoothed_signal_county.sql` pooled with `ROWS BETWEEN {{ pool_window_days }} PRECEDING AND CURRENT ROW` -- a row-count window, not a calendar-date one. Confirmed with real numbers: a published `smoothed_pct_positive` implied 57 pooled tests; the calendar-correct recompute (same math as Check 2's own `rolling_sum_by` cell) said 51. When a `(geo_type, geo_value, age_group)` partition has sparse or gappy real dates -- common with stragglers, or just small geos -- "6 rows back" silently spans far more than 6 real days. This is the same bug class already found and fixed in this notebook's own Python pooling logic; it just never got ported back to the production SQL. Fixed by switching all three window definitions (non-county `pooled`, county's `county_pooled` and `state_pooled`) to `RANGE BETWEEN INTERVAL '{{ pool_window_days }} days' PRECEDING AND CURRENT ROW`. Verified two ways against the real 46-day dataset, not just re-parsed: (1) the exact row above now recomputes to 51, matching the notebook; (2) recomputed every non-county smoothed row (3,787) and every county pre-borrowing pooled count (4,192) directly in SQL with the new window and diffed against the notebook's independent `rolling_sum_by` recompute -- zero disagreements in both. `smoothed_mismatches`/Check 2 and 4's *value* component should now read clean on the next notebook run; Check 3/1 (the raw-signal bug below) are untouched by this fix and still need a real design decision.
- **A TestDate split across multiple drops loses data silently** (Checks 1 & 3), the bigger of the two. Confirmed directly against `main`: `nation/us/total/2026-07-22`'s published `num_tests`, `num_positive`, and `raw_pct_positive` came from three different pipeline runs (`pipeline_run_id` 63, 66, 73 -- drops received 07-23, 07-25, 07-28), each apparently carrying some straggler records dated 07-22. `insert_raw_signal.sql` only ever sees its own run's staging table, so each run's insert for a given key reflects only whatever partial slice of that TestDate its own drop happened to contain, and `ON CONFLICT (...) DO NOTHING` (removed from all three signal-insert SQL files in this same pass -- see "Silently swallowing duplicate-key conflicts" below) let whichever run's insert landed first win, independently, per signal column -- stitching together an internally inconsistent row: three unrelated partial views, one per column. Not a rare edge case: 1,018 of 7,979 published `(time_value, geo_type, geo_value, age_group)` keys for covid alone (~13%) were touched by more than one `pipeline_run_id`. Removing `ON CONFLICT DO NOTHING` changes this from silent corruption into a loud failure the next time it happens, which is strictly better, but isn't a fix -- nothing currently accumulates a TestDate's contributions across multiple drops, so what "processing a drop" should even mean when a later straggler-carrying drop touches an already-published day is a real open design question, not a one-line patch. Not yet decided or fixed.

Both bugs touch the same signal columns -- the raw-insert bug directly corrupts `num_tests`/`num_positive`, which the smoothing window then pools on top of -- so fixing the window math alone wouldn't make Checks 2/4 pass cleanly until the raw-signal accumulation question is also resolved. Fixing both is future work; this pass's job was finding them, which real multi-day data was needed for.

**Silently swallowing duplicate-key conflicts** (code review, 2026-09-04): `insert_raw_signal.sql`, `insert_smoothed_signal.sql`, and `insert_smoothed_signal_county.sql` all inserted with `ON CONFLICT (...) DO NOTHING`. Checked whether any legitimate case needs that silent skip: every run's long table is uniquely named per `(source, file_ts)` and unconditionally dropped-and-recreated (`overwrite: True`), so no run ever appends to another run's table, and a re-trigger of the same drop just recreates its own table empty again -- there's no idempotent-retry scenario at this layer that a real key conflict could be protecting. A conflict here can only mean the SQL computed the same row twice within one run, or (as found above) two different runs' drops both touch the same published key. Removed the clause from all three files; a real conflict now surfaces as a normal Postgres unique-violation error instead of a silent no-op. The long table's primary key (`LONG_TABLE_PRIMARY_KEYS`, applied via `create_and_overwrite_tables.sql`) stays -- it's what makes the removed `ON CONFLICT` actually produce a visible error rather than a silent double-insert, and quartz's real volume (~100K rows over the 46-day window) is nowhere near where nickel's PK-removal-for-bulk-insert-performance tradeoff (see `delphi_nickel/docs/README.md`'s "Assumptions and contracts") would apply.

Still not exercised against real data: nothing left outstanding for the county borrowing logic itself (see the 46-day backfill above), but the two bugs it just turned up (window math, multi-drop accumulation) mean its real-data results aren't trustworthy yet either, pending fixes.

**Smoothing window fixed** (2026-09-04): `insert_smoothed_signal.sql`/`insert_smoothed_signal_county.sql`'s window functions (`pooled`, `county_pooled`, `state_pooled`) switched from `ROWS BETWEEN {pool_window_days} PRECEDING AND CURRENT ROW` to `RANGE BETWEEN INTERVAL '{pool_window_days} days' PRECEDING AND CURRENT ROW` -- see the finding above for why. Verified against the real 46-day dataset two ways rather than just re-parsed: the known-bad row now recomputes to 51 (matching the notebook, not the old 57), and every non-county smoothed row (3,787) and every county pre-borrowing pooled count (4,192) was independently recomputed in SQL with the new window and diffed against the notebook's own `rolling_sum_by` recompute -- zero disagreements in both sets. The multi-drop accumulation bug (raw signal, Checks 1 & 3) is untouched by this and still needs a design decision before it's fixed.

**`find_new_stash_drop` (since renamed to `find_next_stash_drop`) returned the newest uncopied drop, not the oldest** (code review, 2026-09-04): if polling ever missed a cycle -- an outage, a paused DAG -- and multiple new drops piled up in the stash at once, this jumped straight to the newest of them and compared only that one against what's already copied. Once that newest drop was copied, the next run's "newest vs. newest already copied" check would look caught up, silently and permanently skipping every drop in between -- no later re-fetch would ever surface them again, and smoothing depends on strict day-by-day arrival. Fixed to walk drops in chronological order and return the first one past what's already copied, so a gap gets caught up one drop at a time across successive runs instead of jumping ahead. Kept the existing "nothing copied yet -> start from the newest" behavior for a true first-ever run, since live-format drops go back to 2020-12-10 and catching up on that is the backfill DAG's job. Added `test_find_next_stash_drop_catches_up_oldest_first_after_gap` (fails against the old code, passes against the fix) -- the pre-existing `test_find_next_stash_drop_finds_newer` only ever mocked one uncopied drop, so "oldest uncopied" and "newest" coincided and it couldn't have caught this. Renamed from `find_new_stash_drop` shortly after (code review, 2026-09-15) -- "new" read ambiguously as "newest" (which is exactly the bug above), whereas "next" reads unambiguously as "next in line to process."

**Bug B, dug into further, proposal written** (2026-09-09): confirmed at the individual raw-record level, not just aggregated numbers -- pulled the real Aug 1st and Aug 2nd drops directly from the lake, compared rows for the same county/TestDate, and found Aug 2nd's one record has a different `ResultId` and a higher `TestNumber` than any of Aug 1st's three -- a genuinely new test, not a resend or correction of one of the earlier ones. So the published count dropping from 2.886 to 0.962 when Aug 2nd's run overwrote Aug 1st's is confirmed data loss, not a legitimate revision. Also checked why the versioning system doesn't already save us here: it doesn't silently drop updates (an earlier working theory that turned out wrong -- `make_versioning_tasks` correctly versions the same key across runs, confirmed via the audit table showing a proper close-and-reopen). The actual gap is one level up -- each run computes its own isolated slice as "the new value" instead of an accumulated total, and versioning just faithfully records whatever it's handed. Real distribution of how late stragglers arrive (`covid_ag_num_tests`, current dataset): 52% within 1 day, 87% within 7, 93% within 14, 97.5% within 30, max observed 90 days -- a real long tail, not a rare edge case. Full proposal, including why upstream doesn't have this problem (persistent raw-record cache + re-derive-the-window-every-run, which we could match cheaply since our own lake already retains every raw file permanently -- 2.6MB across 202 files so far) in `docs/raw_accumulation_proposal.md`. Implementation started the same day -- see the next entry.

**Bug B, raw-signal accumulation implemented and verified** (2026-09-09): `quartz.quartz_raw_records` (permanent, keyed on `result_id` -- checked against all 202 real lake files, 56,246 rows, zero collisions; `TestNumber` alone would have been wrong, 5,534 real cross-assay collisions found in the same check, covid and flu each run their own independent counter). `normalize_table.sql` now carries `result_id` through; `accumulate_raw_records.sql` folds each drop in, `ON CONFLICT DO NOTHING`; a new `get_affected_dates` task finds every date a drop touched; `aggregate_by_zip.sql` now re-derives those dates from the full accumulated table instead of the drop's own partial slice. `insert_raw_signal.sql` needed no changes at all -- it already just inserts whatever's in its source table, no "today" concept baked in. Verified against the exact real Aug 1st/2nd example from the finding above: manually replayed both drops, `aggregate_by_zip` now correctly produces 4 tests for county 01073/2026-07-31 (all 4 real records), not 1. Confirmed again via a real backfill trigger, 5/5 runs succeeded, and the corrected value (3.848, properly apportioned) really does land in `main_audit`. `quartz_raw_records` survives `drop_temp_tables_by_pattern` cleanup across real runs with no explicit exclusion needed -- its name has no `file_ts` in it, so it structurally can't match the per-run cleanup pattern.

Smoothing deliberately stays scoped to one date per run for now (a new `today_date` filter on `insert_smoothed_signal*.sql`'s `today_counts`/`county_today`/`state_today`) -- letting it see every affected date would immediately re-expose the separate, already-flagged `MIN(time_value)` anchor bug (see "Order of processing" above) to a wider, disjoint set of dates, likely producing wrong smoothed values rather than right ones. Not yet done: the smoothing re-trigger itself, and the county/state borrowing ripple -- both still open per the proposal's remaining scope questions.

**Smoothing re-trigger implemented** (2026-10-06).
A prod-vs-legacy parity check after the first full prod backfill found smoothed values biased high by about +0.3pp (median absolute difference 0.3-0.9pp by geo level), while raw signals matched.
Cause: each smoothed value was computed once, from day-1 counts, and never revised (1,911 of 1,914 nation smoothed cells had one version, while nation `num_tests` had more than three versions for 1,997 dates).
Recomputing smoothed from the latest raw counts with the same formula matched legacy to a median of 0.02-0.05pp.
The smoothed templates now drop the `today_date` filter and re-smooth every date whose window holds an affected date (each affected date plus the following 6 days), with each date's window bounded by a `target_dates` CTE instead of `MIN(today_counts)`.
This also fixes a second issue: the old window read the previous 6 days from `main` as it stood before the run, ignoring the same run's stragglers for those days.
Benchmarked on 29 replayed prod runs from the Omicron peak: smoothed SQL went from about 0.5s to 5s per run and changed smoothed rows from about 3.4k to 46k per run (versioning goes from about 68k to 110k changed rows), roughly +20-25% per drop.
Still open: county smoothing only emits for counties with tests on the target date itself, which likely explains the remaining borrowed county cells legacy has and we do not; hrr/msa still do not borrow.

**Real gap found during this verification, then fixed the same day**: a correction only becomes the *currently open* value if nothing has processed a later date in between. `main_audit` confirmed the correct value (3.848) landed for the interval `[2026-08-02, 2026-08-03)`, but the currently-open value for that same key stayed the old 0.962 -- because 2026-08-03 had already been processed by the time the correction arrived, so it correctly closed as a historical interval rather than becoming current. Same mechanism behind the original nation/us/total/2026-07-22 finding (pipeline runs 63/66/73).

Fixed with a new `propagate_correction_if_needed` task (`quartz_pipeline.py`): checks whether this run's own `report_ts_nominal` is already behind `MAX(report_ts_nominal)` in `versioning.pipeline_runs`; if so, re-submits the same corrected rows at that later date, reusing `versioning.run_versioning_ingest` directly (the same ingest SQL `versioning_ingest_task` itself calls) rather than a second full `make_versioning_tasks` task group -- the queue/refresh/finalize/dequeue machinery in that group coordinates *separate* drops against each other, which isn't what this is. Verified against the exact same real example: re-triggered the Aug 2nd drop a second time, and the currently-open value for county 01073/2026-07-31 went from 0.962 to the correct 3.848, fully traceable in `main_audit` (`raw_file_name = 'propagated-correction:<run_id>'`). Confirmed it only fires when actually needed -- across 42 real pipeline runs, exactly 1 propagation event, the one deliberate out-of-order reprocess used to test it. One accepted residual risk, not fully eliminated: this task's own `max_active_tis_per_dag=1` self-serializes it, but doesn't extend to *another* run's normal `versioning_ingest_task`, so the two could in principle still overlap -- accepted given how narrow this path is. Full writeup in `docs/raw_accumulation_proposal.md`.

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

One set per (assay, signal-kind) combination: 2 assays x 4 signal kinds = 8 signals, each carrying `age_group` as a dimension (7 values) rather than 7 separate signals per kind -- see "Values" above.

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

Source name: `quartz` (schema/pipeline dag_id shared by both assays; asset/backfill dag_ids stay per-assay -- `quartz_covid_asset_ingestion`/`quartz_covid_backfill_asset`, `quartz_flu_asset_ingestion`/`quartz_flu_backfill_asset`).

Signal names: `covid_ag_{num_tests,num_positive,raw_pct_positive,smoothed_pct_positive}` and the equivalent `flu_ag_*` set, each broken out by the separate `age_group` column (`total, age_0_4, age_5_17, age_18_49, age_50_64, age_65plus, age_0_17`) rather than a name suffix -- matches pophive/nickel's shape. See `dags/delphi_quartz/utils/constants.py::AGE_GROUPS`/`SOURCES`/`signal_name()`.

**2026-09-03**: switched from baking `age_group` into the signal name (`covid_ag_num_tests_age_0_4`) to a real column in `LONG_TABLE_PRIMARY_KEYS`, matching pophive/nickel instead of being the one signal source in this repo with age baked into the name. Touched `aggregate_by_zip.sql` (wide 14-column output -> long, one `UNION ALL` block per age group), all three `insert_*signal*.sql` templates (age_group threaded through every CTE/join/partition key, including the county-borrowing query -- borrowing is now computed independently per age group), `geomap_all_levels` (`age_group` added to `group_by_cols`), and `insert_all_signals` (dropped the per-age-group Python loop -- one call per `geo_res` now covers all 7 ages via `GROUP BY`/`PARTITION BY` inside the SQL instead of 7 separate executions). Verified end-to-end against real data for both assays, including the county-borrowing path, after wiping the old-schema local data (too little real data yet to be worth a migration).

**Parent-geo borrowing removed, gap-day fill added** (2026-10-08).
Context: after the re-smoothing fix, the remaining smoothed gaps against legacy were cells legacy publishes and we did not. Two causes were checked against covidcast-indicators `quartz_covidtest` (local checkout `db056ca3`) and against the other pipelines in this repo.
- **Borrowing: removed everywhere.** Legacy tops undersampled county/hrr/msa regions up to `MIN_OBS` with tests from a parent state (`constants.PARENT_GEO_RESOLUTIONS`, `data_tools._geographical_pooling`), and picks an hrr/msa's parent as the alphabetically last state it touches (`geo_maps.add_parent_state` uses `groupby(...).max()`). No other pipeline in this repo borrows; they censor small regions instead (claims deletes denominators under 100, nickel uses a published-geo keep list). Only `quartz_covidtest` borrowed among the legacy indicators; the claims-family ones used megacounties. We decided borrowing is not worth carrying into the new pipeline, so county now matches nation/state/hhs/hrr/msa: smoothed values under `MIN_OBS` pooled tests are suppressed. `insert_smoothed_signal_county.sql` and `BORROWING_GEO_LEVELS` are deleted. Expect fewer small-region smoothed cells than legacy, mostly cells where legacy reports `sample_size` exactly 50.
- **Gap days: filled.** Legacy's `data_tools.fill_dates` zero-fills every missing day before pooling, so it publishes a smoothed value on a day a region had no tests as long as its 7-day window clears `MIN_OBS`. This repo's shared smoother (`docs/SMOOTHING.md`) also emits gap days within window reach. `insert_smoothed_signal.sql` now pools each target date over its calendar window by a range join instead of a window function, so a region gets a value on any target date whose window holds data. Unlike the shared smoother there is no minimum count of real days in the window; the `MIN_OBS` gate alone decides, as in legacy.
- **Megacounties: not done, out of scope for now.** Legacy's `geo_maps.add_megacounties` publishes a per-state `XX000` rest-of-state county. The claims port in this repo also dropped megacounties.

## Vendor name leftovers

Each of these needs state outside the repo to change, so the code still uses `quartz`.

- **Lake S3 prefix** (`S3_KEY_PREFIX`).
  `find_next_stash_drop` reads the lake as its watermark of copied drops.
  Copy every object from `quartz/` to `quartz/` in the dev and prod buckets, then set `S3_KEY_PREFIX = PIPELINE_ID` in the same deploy.
  Changing the constant first makes the sensor see an empty lake and jump to the newest stash drop, which skips every drop in between for good.
  Update the S3 keys in `tests/delphi_quartz/` at the same time.
- **Stash connection id** (`STASH_AWS_CONN_ID`).
  The connection lives in each Astro deployment's UI.
  Add `quartz_default` with the same credentials and `bucket_name` extra on dev, experimental, and prod, rename the constant and the local `airflow_settings.yaml` entry and the conn id in `tests/delphi_quartz/`, deploy, then delete `quartz_default`.
- **Stash bucket env var** (`QUARTZ_STASH_S3_BUCKET`).
  Only a fallback when the connection has no `bucket_name` extra.
  Check whether any Astro deployment sets it; if so, add `QUARTZ_STASH_S3_BUCKET` there, rename it in `constants.get_stash_bucket` and the `Justfile`, deploy, then remove the old variable.
- **Stash prefixes** (`quartz-sars/`, `quartz-flu/` in `SOURCES`).
  The process that drops files into the stash bucket is outside this repo and owns this layout.
  Either have its owner write to new prefixes and move the history, or move the prefixes into the connection's extra so they leave the code.
  Update the `Justfile` seed step, `tools/trigger_local.py`, and `tests/delphi_quartz/` with them.

These keep the vendor name for good: the raw CSV header (`DeviceSerNum` and the rest of `ALL_SOURCE_COLUMNS`) is the vendor's export format; references to other repos (`quartz_covidtest` and PR #181 in covidcast-indicators, the legacy `quartz` table in delphi-epidata) name code that lives there; migration 0014 names the schema as it was.
