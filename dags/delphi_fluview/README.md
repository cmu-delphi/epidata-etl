# FluView

Airflow port of the legacy `delphi-epidata/src/acquisition/fluview` acquisition.
This file explains how the pipeline works and holds the reference facts about
the source and the legacy data that the migration still needs. The design
decisions (what to publish, naming, geo handling) live in
`INDICATOR_ANALYSIS_SUMMARY.md`; where a section below implements one it says
so rather than repeating the argument.

- Legacy source: [delphi-epidata/src/acquisition/fluview](https://github.com/cmu-delphi/delphi-epidata/tree/dev/src/acquisition/fluview).
- Upstream: the CDC FluView dashboard's internal API. See "Data access" in the
  analysis summary for the endpoints and what they return.

## Glossary

- **Geo tier**: one of CDC's four geographic levels, `nat`, `hhs`, `cen`, `sta`.
  CDC serves one zip per geo tier.
- **Sheet**: one of the three CSVs inside each zip: `ilinet`, `resp_lab_clinical`
  (clinical labs), `resp_lab_ph` (public health labs). Each sheet becomes its own
  versioned table and cast-api source.
- **Pull**: one download from CDC: four zips (one per geo tier) holding twelve
  sheets, all sharing one timestamp.
- **Issue**: CDC's epiweek of publication, `YYYYWW`, e.g. `202631`. The asset DAG
  runs once per issue; the backfill runs once per pull.
- **source_date**: the `YYYYMMDD` folder in the S3 key. Live pulls use the pull
  date; pseudo-raw files use the issue's earliest legacy `release_date`.
- **report_ts_nominal**: the key's stamp, read by `nominal_ts_from_key`; the
  versioning system uses it as the version time. Every pull is its own version,
  including same-day pulls (see `docs/REPORT_TIME.md`).
- **Raw table**: one all-text Postgres table per sheet, `fluview.<sheet>_raw_<ts>`,
  holding the CDC rows with safe column names.
- **Normalized table**: `fluview.<sheet>_norm_<ts>`, the raw table with typed
  values, `geo_type`/`geo_value` and `time_value`, plus reconstructed `ny` rows.
- **Long table**: `fluview.<sheet>_long_<ts>`, one row per
  `(signal, geo_type, geo_value, fill_method, time_value, value)`.
- **Versioned table**: `fluview_versioned.<sheet>`, the SCD2 history the cast-api
  source reads.
- **Pseudo-raw file**: a zip built from the legacy table for an issue CDC files
  do not exist for; its only member is `ILINet.csv`.
- **Archive**: `_local/flu_data_archive.tar.gz`, the legacy system's saved CDC zips.
- **Replay**: running the backfill DAG over archive and pseudo-raw zips uploaded
  in the live S3 layout.

## Pipeline

### Asset DAG

`fluview_asset.py` (`fluview_asset_ingestion`) runs Fridays at noon UTC and polls
the CDC metadata endpoint hourly, for up to seven days, until the current issue
is greater than the Airflow Variable `fluview_last_issue`. It then downloads one
zip per geo tier for the current and prior season and writes each to S3
unchanged as `fluview/<YYYYMMDD>/<tier>_<YYYYMMDDTHHMMSS>.zip`. All four zips
share one timestamp, stamped once in the sensor. One asset, `fluview/pull`,
carries the four keys as `s3_keys`. The variable is updated after the asset is
emitted.

S3 stores CDC's zips verbatim so the pipeline owns every transformation. This
matches the rest of the repo and gives the live feed, the archive and the
pseudo-raw files one file type.

### Pipeline DAG

`fluview_pipeline.py` (`fluview`) fires on `fluview/pull`. `resolve_pipeline_config`
reads the four keys, parses the timestamp from the first one (the `nat` zip, which
is also recorded as `raw_file_name`) and derives the raw, normalized and long
table names per sheet. Each step below is one task that loops over the `SHEETS`
registry in `utils/constants.py`:

    pull -> normalize -> reconstruct_ny -> melt_to_long -> <sheet>_versioning

- **pull** (`utils/fluview_tasks.py`) reads each geo tier's zip once, picks each
  sheet's member by name suffix, drops CDC's one-line preamble, reads the CDC
  header on line 2, maps each name through `CDC_TO_RAW_COLUMN` and lays the rows
  out in the raw table's column order. A column the file lacks loads as empty; an
  unknown CDC name fails the pull, which is wanted when CDC adds a column. The
  stock `S3ToPostgresOperator` cannot do this (zip, preamble, unsafe header
  names). A zip lacking a sheet's member contributes nothing to that sheet, so a
  sheet that does not exist for an old issue gets a header-only raw table and
  runs to completion with zero rows.
- **normalize** (`normalize_table.sql`) casts value columns to doubles (`X` and
  empty become NULL), maps `REGION TYPE`/`REGION` to `geo_type`/`geo_value` (table
  below), sets `fill_method = 'source'` and computes `time_value` as the epiweek's
  week-ending Saturday. Rows with a non-empty `SEASON_DESCRIPTION` (the public
  health lab state geo tier) use week 40 of the season's starting year; all other
  rows use `YEAR` and `WEEK`. Every raw table has all three time columns so both
  time shapes share one table.
- **reconstruct_ny** (`reconstruct_ny.sql`) inserts a synthetic `ny` row per week
  into each sheet's normalized table from `nyc` and `ny_minus_nyc`, implementing
  the combine rule in the analysis summary. Count columns are summed; rate columns
  are recomputed as pooled ratios from the summed numerators and denominator. A
  week needs both parts present, a column is filled only when both parts have a
  value, and a rate needs a positive summed denominator. `ny` rows carry
  `fill_method = 'nyc_plus_ny_minus_nyc'`. Each sheet reconstructs from its own
  table; every rate's numerator and denominator live in the same sheet.
- **melt_to_long** (`melt_to_long.sql`) unpivots the value columns into the long
  shape with one VALUES-lateral scan, renaming columns to published signal names
  and dropping NULL values. Each row carries an `age_group` key: the ILINet age
  columns become strata of `num_ili` (`0-4`, `5-24`, `25-64`, `25-49`, `50-64`,
  `65+`) and every other column gets `all`, the same vocabulary PopHIVE and
  Nickel use. A signal's `exclude_geo_types` nulls it for those geo types
  first; this is how state-level weighted ILI is dropped.
- **versioning** runs the shared SCD2 task group once per sheet into
  `fluview_versioned.{ilinet,resp_lab_clinical,resp_lab_ph}`. The queue keys on
  `(dag_id, version_table_name)`, so the three tables version independently even
  though they share a run. The ledger guard counts only ledger entries at or
  after the incoming `report_ts_nominal`, so zero-row runs for old issues (lab
  sheets before 201839) leave harmless entries.

### Three tables, one DAG

Each sheet is its own cast-api source over its own versioned table (naming is
in the analysis summary under "Display names"):

| Sheet               | Zip member                      | cast-api source             | Table                                 |
|---------------------|---------------------------------|-----------------------------|---------------------------------------|
| `ilinet`            | `ILINet.csv`                    | `fluview_ilinet`            | `fluview_versioned.ilinet`            |
| `resp_lab_clinical` | `*NREVSS_Clinical_Labs.csv`     | `fluview_resp_lab_clinical` | `fluview_versioned.resp_lab_clinical` |
| `resp_lab_ph`       | `*NREVSS_Public_Health_Labs.csv`| `fluview_resp_lab_ph`       | `fluview_versioned.resp_lab_ph`       |

Separate tables rather than one: a cast-api source is a table, and the per-table
metadata views (`*_time_value`, `*_all_versions`) would otherwise mix the seasonal
public health lab state geo tier (always week 40) into ILINet's time range.
Signal names carry no sheet prefix because the source already says which sheet a
signal came from; `total_specimens`, `positive_a` and `positive_b` appear in both
lab sources and mean different measurements. The sheets stay in one DAG because
they are one CDC download and one issue.

### Geo mapping

| REGION TYPE      | geo_type          | geo_value                                      |
|------------------|-------------------|------------------------------------------------|
| National         | `nation`          | `us`                                           |
| HHS Regions      | `hhs`             | region number                                  |
| Census Regions   | `census_division` | division number `1`-`9`                        |
| States           | `state`           | two-letter abbreviation; `nyc`, `ny_minus_nyc` |

CDC sends census divisions as names ("New England"); `normalize_table.sql` maps
the nine names to numbers and also accepts a bare number, which the pseudo-raw
files use. Numeric `census_division` matches the geomap crosswalk, nssp and
sleepcycle; legacy `cen1`..`cen9` are divisions `1`..`9`. The state geo tier
also carries `dc`, `pr`, `vi`, `gu`, `mp` and `as`.

## Legacy replay

Two tools turn the legacy material into zips in the live S3 layout, with the
issue added to the name: `fluview/<YYYYMMDD>/<tier>_<issue>_<YYYYMMDDTHHMMSS>.zip`
(live files omit the issue). Both write under `_local/prod_bucket_mirror/` by default.

- `tools/legacy_data/fluview_archive_to_raw.py` copies archive zips for issues
  at or after 201740 into the live layout without unpacking. By default it keeps,
  per issue, the last pull that has all four geo tiers (falling back to the last
  pull at all, with a warning), but keys it by the issue's *first* pull date at
  `T000000`, which is legacy's `release_date`. Legacy itself kept the first
  release date and the last values; keying by the last pull's real time would
  make as-of queries lag legacy by up to a week, and the first pull is sometimes
  a placeholder that CDC filled in later (202410, 202511). The reverse also
  happens: CDC's metadata, which names the issue, can lag its data, so a pull
  can carry the next week's release under the old label (202536 on 2025-09-19).
  Such pulls are listed in the tool's `EXCLUDED_PULLS`, and extraction fails if
  a chosen zip holds a week past its issue. The tool fails if two issues share a
  first pull date. This reproduces legacy's final state with about one
  fifteenth of the runs; repeated pulls would add versions and `pipeline_runs`
  rows without changing the final state. `--all-pulls` replays every pull, one version
  per pull. In the bucket, the replay zips' `T000000` stamps are replaced with
  `T150000` UTC by `tools/raw_fixes/2026-10-13_fluview_stamps.csv` (see
  `docs/REPORT_TIME.md`, "Fixing raw file timestamps").
- `tools/legacy_data/fluview_to_pseudo_raw.py` writes ILINet-only zips for
  issues at or before 201739 from the legacy table (a local DuckDB copy made by
  `tools/legacy_data/copy_fluview.py`), national, HHS and census geo tiers only.
  `source_date` is the issue's earliest legacy `release_date`; the tool fails if
  two issues share one. Census divisions are written as numbers. Legacy NULLs
  become `X`.

`fluview_backfill_asset.py` (`fluview_backfill_asset`) lists the `fluview/`
prefix between the `start_date` and `end_date` params, groups the zips by
`(source_date, pull timestamp)`, orders the keys `nat, hhs, cen, sta` and emits
one `fluview/pull` event per pull through the run queue, so the pipeline runs
once per pull in date order, then pull order. With `latest_file_per_date` only
the last pull per `source_date` is emitted. Zips for issues before 201839 lack
lab members; the pipeline creates header-only raw tables for those sheets.

Issues before 201740 are partial snapshots, often a single season. Replaying
them is safe because the versioning system only closes absent rows on patch
inserts (`ingest-delete.sql`).

## Legacy data reference

- Legacy table `epidata.fluview` (2.84M rows) holds 1,065 issues, 200347 through
  202631. Columns: `release_date`, `issue`, `epiweek`, `region`, `lag`, `num_ili`,
  `num_patients`, `num_providers`, `wili`, `ili`, `num_age_0..5`.
- Legacy age columns map to CDC header names as follows: `num_age_0` is `AGE 0-4`,
  `num_age_1` is `AGE 5-24`, `num_age_2` is `AGE 25-64`, `num_age_3` is `AGE 25-49`,
  `num_age_4` is `AGE 50-64`, `num_age_5` is `AGE 65`. The CSV column order differs
  from the numbering, so the mapping is not positional.
- The archive (1.8 GB, about 37,000 zips, also holding unrelated Google Flu Trends
  CSVs) stores every legacy pull as four geo-tier zips,
  `ilinet_{nat,hhs,cen,sta}_<issue>_<YYYYMMDD>_<HHMMSS>.zip`. It covers issues 201740
  through 202631, exactly the 456 legacy issues at or after 201740. Both sides lack
  202539 through 202544, a CDC outage.
- Issues before 201740 (609 issues, 198,813 rows) exist only as legacy table rows,
  for the national, HHS and census geo tiers. HHS regions start at issue 200949,
  census divisions at 201611.
- Lab sheets appear in the archive from issue 201839, matching when the legacy
  clinical and public health lab tables started. Lab sheets never need pseudo-raw
  files. The legacy `fluview_clinical` and `fluview_public` tables were not copied;
  the legacy public labs loader had been disabled after CDC added the `A (H5)` column.
- Nearly every issue was pulled 15 to 25 times (legacy cron ran about three times
  a day until the issue advanced); 1,814 (geo tier, issue) pairs have more than
  one pull. Issue 202538 has pulls spread across 50 days of the CDC outage. Legacy
  kept the first `release_date` and the last values.
- Only four pre-2017 issues carry two release dates, always adjacent days, and no
  two issues share a `MIN(release_date)`.

## CDC file format reference (2017 to 2026)

- Every sheet CSV is: line 1 a one-line human preamble, line 2 the CDC header,
  then data rows with `X` for suppressed cells. The lab preambles are quoted
  paragraphs but stay on a single physical line.
- The ILINet header has been stable since 2017. Public health labs gained `A (H5)`
  around issue 202431. The lab zip members are `WHO_NREVSS_*` before 2026 and
  `ICL_NREVSS_*` after; the pull matches them by suffix.
- The census geo tier's `REGION TYPE` is `Census Regions` and `REGION` is a
  division name, not a number. National rows carry `REGION` = `X`.
- Header cells and some values carry stray trailing spaces (`Season 2023-24 `).
- The public labs state geo tier carries American Samoa (9,596 archive rows), Guam
  and the Northern Mariana Islands. Legacy published `as` and `gu`.

### Annotated sheet schemas

Zips are stored verbatim at `fluview/<YYYYMMDD>/<tier>_<issue>_<pull ts>.zip`, one
per geo tier (`nat`, `hhs`, `cen`, `sta`). Examples below are from issue 202631
(`fluview/20260814/`). Pseudo-raw zips for pre-201839 issues hold only `ILINet.csv`.

**`ILINet.csv`**: outpatient influenza-like illness from sentinel providers.

```
REGION TYPE,REGION,YEAR,WEEK,% WEIGHTED ILI,%UNWEIGHTED ILI,AGE 0-4,AGE 25-49,AGE 25-64,AGE 5-24,AGE 50-64,AGE 65,ILITOTAL,NUM. OF PROVIDERS,TOTAL PATIENTS
National,X,2024,40,1.90509,1.8485,10165,12448,X,17720,4647,4696,49676,4253,2687374
States,Alabama,2024,40,X,1.70306,X,X,X,X,X,X,758,106,44508
```

| Column | Meaning |
|---|---|
| `REGION TYPE`, `REGION` | Geo tier and unit: `National` / `X`; `HHS Regions` / `Region 1`..`Region 10`; `Census Regions` / division name; `States` / full state name, plus `New York City` and `New York` (NY minus NYC). See "Geo mapping". |
| `YEAR`, `WEEK` | MMWR year and week of the observation. |
| `% WEIGHTED ILI` | ILI visits as a percent of all visits, population-weighted across states. Never reported at state level. |
| `%UNWEIGHTED ILI` | `ILITOTAL / TOTAL PATIENTS * 100`. |
| `AGE 0-4`, `AGE 5-24`, `AGE 25-49`, `AGE 50-64`, `AGE 65` | ILI visit counts by age band. `AGE 25-64` is a retired coarser band, `X` in modern issues. All age counts are suppressed at state level. |
| `ILITOTAL` | Total ILI visits. |
| `NUM. OF PROVIDERS` | Sentinel providers reporting that week. |
| `TOTAL PATIENTS` | Total outpatient visits, the denominator. |

**`ICL_NREVSS_Clinical_Labs.csv`**: clinical laboratory testing (`WHO_NREVSS_*` before 2026).

```
REGION TYPE,REGION,YEAR,WEEK,TOTAL SPECIMENS,TOTAL A,TOTAL B,PERCENT POSITIVE,PERCENT A,PERCENT B
National,X,2024,40,66165,390,56,0.674072,0.589436,0.0846369
```

Specimens tested, counts positive for influenza A and B, and the matching
percents of specimens.

**`ICL_NREVSS_Public_Health_Labs.csv`**: public health laboratory typing and subtyping.

```
REGION TYPE,REGION,YEAR,WEEK,TOTAL SPECIMENS,A (2009 H1N1),A (H3),A (Subtyping not Performed),B,BVic,BYam,H3N2v,A (H5)
National,X,2024,40,1495,104,95,27,0,5,0,0,4
```

| Column | Meaning |
|---|---|
| `A (2009 H1N1)`, `A (H3)`, `A (Subtyping not Performed)` | Influenza A positives by subtype. |
| `B`, `BVic`, `BYam` | Influenza B positives: lineage not determined, Victoria, Yamagata. |
| `H3N2v` | Variant (swine-origin) H3N2. |
| `A (H5)` | Avian H5; absent before issue 202431. |

The state geo tier of this sheet is seasonal, not weekly. Its header replaces
`YEAR,WEEK` with `SEASON_DESCRIPTION` and each row is a whole-season cumulative
count; `normalize_table.sql` assigns these rows to week 40 of the season's
starting year.

```
REGION TYPE,REGION,SEASON_DESCRIPTION,TOTAL SPECIMENS,A (2009 H1N1),A (H3),A (Subtyping not Performed),B,BVic,BYam,H3N2v,A (H5)
States,Alabama,Season 2024-25,820,182,198,20,4,0,0,0,0
```

## Known differences from legacy

A cell-level diff at issue 202632 has zero unexplained cells. The one value-level
difference is legacy `ny` sitting about 4 patients per week above
`nyc + ny_minus_nyc`. The cause is CDC's own hierarchy: HHS region 9 and census
division 9 carry six providers of Pacific-territory volume that no state row
attributes, and legacy's least-squares imputation smeared that into `ny`. The
summed value this pipeline publishes is the defensible one.

- Legacy dropped an ILINet row when unweighted ILI was `X` and a lab row when total
  specimens was `X`. This pipeline keeps every non-null cell, so it publishes more rows.
- Legacy coalesced unweighted ILI into `wili` when weighted was missing. This
  pipeline publishes `wili` only where CDC reports it and never at state level.
- Eight states are suppressed, not absent, from issue 202539 on: AK, CT, HI, NYC,
  OK, OR, SD, UT.
- Legacy's pre-2017w40 synthetic state geo tier (`fluview_imputed`) has no
  counterpart here. Historical comparisons must run per issue, not on the flat
  latest table.
- Legacy wrote `0` for `num_age_2` (`AGE 25-64`) when CDC sent `X`; this pipeline
  publishes nothing. Seen in issues 202053 and 202410 (40 cells, all zero).
- Legacy never published single-provider weeks with zero patients (`ct` in 2018
  and 2019, `dc` in 2021 to 2023, 297 cells); this pipeline keeps them.

A full local replay of all 1,065 issues (2026-09-02) found zero value mismatches
against legacy over 16.7M matched cells. Every remaining difference is one of the
items above. The harness is `_local/tools/fluview_compare_legacy.py`.

A one-off analysis of CDC's internal consistency (national versus sum of regions)
over the archive lives outside the repo in `_local/tools/fluview_source_quality.py`.
When comparing, filter residuals to weeks where every member reported, otherwise
suppression at the reporting frontier dominates.

## Next steps

- Upload `_local/prod_bucket_mirror/fluview/` (2,842 zips) to the production bucket
  and run the backfill DAG in one run; `AIRFLOW__CORE__MAX_MAP_LENGTH` must
  exceed 1,065 mapped events (the default is 1,024).
- Cut over from the legacy acquisition.
- Before publishing, check whether cast-api validates `geo_value` against a list
  that lacks `as` and `gu`.
