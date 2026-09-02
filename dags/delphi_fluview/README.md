# FluView

Port of the legacy `delphi-epidata/src/acquisition/fluview` acquisition to this
Airflow project. This file explains how the pipeline works and records what we
learned about the source and the legacy data during the migration. The design
decisions themselves (what to publish, naming, geo handling) live in
`INDICATOR_ANALYSIS_SUMMARY.md`; where a section below implements one of them it
says so rather than repeating the argument.

- Legacy source: [delphi-epidata/src/acquisition/fluview](https://github.com/cmu-delphi/delphi-epidata/tree/dev/src/acquisition/fluview).
- Upstream: the CDC FluView dashboard's internal API. See "Data access" in the
  analysis summary for the endpoints and what they return.

## Pipeline

Two words recur below. A **geo tier** is one of CDC's four geographic levels,
`nat`, `hhs`, `cen` and `sta`; CDC serves one zip per geo tier. A **sheet** is
one of the three CSVs inside each zip, `ilinet`, `resp_lab_clinical` and
`resp_lab_ph`. A pull is therefore four zips and twelve sheet files.

`fluview_asset.py` polls the CDC metadata endpoint weekly until the current issue
advances past the Airflow Variable `fluview_last_issue`, downloads one zip per
geo tier, and writes each of the zip's three sheets to S3 as
`fluview/<YYYYMMDD>/<sheet>_<tier>_<YYYYMMDDTHHMMSS>.csv.gz`, verbatim. One
asset per sheet (`fluview/ilinet`, `fluview/resp_lab_clinical`,
`fluview/resp_lab_ph`) carries the four geo-tier keys.

`fluview_pipeline.py` fires when all three assets have been emitted for a pull and
runs the same chain for every sheet, driven by the `SHEETS` registry in
`utils/constants.py`:

    pull -> normalize -> reconstruct_ny -> melt -> versioning

- **pull** (`utils/fluview_tasks.py`) streams the geo-tier files, drops CDC's one-line
  preamble, reads the CDC header on line 2, maps each name through
  `CDC_TO_RAW_COLUMN` and lays the rows out in the raw table's column order. A
  column the file lacks loads as empty; an unknown CDC name fails the pull, which
  is wanted when CDC adds a column. This is why the stock `S3ToPostgresOperator`
  is not used. An empty key list still creates a header-only raw table, so sheets
  that do not exist for old issues run to completion with zero rows.
- **normalize** (`normalize_table.sql`) casts value columns to doubles (`X` and
  empty become NULL), maps `REGION TYPE`/`REGION` to `geo_type`/`geo_value` (table
  below), and computes `time_value` as the epiweek's week-ending Saturday. Rows
  with a non-empty `SEASON_DESCRIPTION` (the public-health-lab state geo tier)
  use week 40 of the season's starting year; all other rows use `YEAR` and
  `WEEK`. Every raw table has all three time columns so the two geo tiers share
  one table.
- **reconstruct_ny** (`reconstruct_ny.sql`) inserts a synthetic `ny` row per week
  into the normalized table from `nyc` and `ny_minus_nyc`, implementing the combine
  rule in the analysis summary: count columns are summed, rate columns are
  recomputed as pooled ratios from the summed numerators and denominator, and a
  column is only filled when both parts have a value. `ny` rows carry
  `fill_method = 'nyc_plus_ny_minus_nyc'`; everything else is `'source'`.
- **melt** (`melt_to_long.sql`) unpivots the value columns into
  `(signal, geo_type, geo_value, fill_method, time_value, value)` with one
  VALUES-lateral scan, renaming columns to published signal names and dropping
  NULLs. `exclude_geo_types` on a signal nulls it for those geo types first; it is
  how state-level weighted ILI is dropped.
- **versioning** runs the shared SCD2 task group once per sheet into
  `fluview_versioned.{ilinet,resp_lab_clinical,resp_lab_ph}`. The queue keys on
  `(dag_id, version_table_name)`, so the three tables version independently even
  though they share a run.

### Three tables, one DAG

Each sheet is its own cast-api source over its own versioned table (the naming
decision is in the analysis summary under "Display names"):

| Sheet                               | cast-api source             | Table                                 |
|-------------------------------------|-----------------------------|---------------------------------------|
| `ILINet.csv`                        | `fluview_ilinet`            | `fluview_versioned.ilinet`            |
| `ICL_NREVSS_Clinical_Labs.csv`      | `fluview_resp_lab_clinical` | `fluview_versioned.resp_lab_clinical` |
| `ICL_NREVSS_Public_Health_Labs.csv` | `fluview_resp_lab_ph`       | `fluview_versioned.resp_lab_ph`       |

Separate tables rather than one `main`: a cast-api source is a table, and the
per-table metadata views (`*_time_value`, `*_latest`) would otherwise mix the
seasonal public-health-lab state geo tier (always week 40) into ILINet's time
range. Signal names carry no sheet prefix because the source already says
which sheet a signal came from; `total_specimens`, `positive_a` and
`positive_b` therefore appear in both lab sources and mean different
measurements. The sheets stay in one DAG because they are one CDC download and
one issue.

### Geo mapping

| REGION TYPE      | geo_type          | geo_value                                      |
|------------------|-------------------|------------------------------------------------|
| National         | `nation`          | `us`                                           |
| HHS Regions      | `hhs`             | region number                                  |
| Census Divisions | `census_division` | division number `1`-`9`                        |
| States           | `state`           | two-letter abbreviation; `nyc`, `ny_minus_nyc` |

CDC sends census divisions as names ("New England"); `normalize_table.sql` maps
the nine names to numbers and also accepts a bare number, which the pseudo-raw
replay files use. Numeric `census_division` matches the geomap crosswalk, nssp and
sleepcycle; legacy `cen1`..`cen9` are divisions `1`..`9`. The state geo tier
also carries `pr`, `vi`, `dc`, `gu`, `mp` and `as`.

## Legacy data inventory

- Legacy table `epidata.fluview` (local DuckDB copy via `tools/legacy_data/copy_fluview.py`,
  2.84M rows) holds 1,065 issues, 200347 through 202631. Columns: `release_date`, `issue`,
  `epiweek`, `region`, `lag`, `num_ili`, `num_patients`, `num_providers`, `wili`, `ili`,
  `num_age_0..5`.
- Legacy age columns map to CDC header names as follows: `num_age_0` is `AGE 0-4`,
  `num_age_1` is `AGE 5-24`, `num_age_2` is `AGE 25-64`, `num_age_3` is `AGE 25-49`,
  `num_age_4` is `AGE 50-64`, `num_age_5` is `AGE 65`. The CSV column order differs from
  the numbering, so the mapping is not positional.
- Legacy stored every CDC pull as four geo-tier zips,
  `ilinet_{nat,hhs,cen,sta}_<issue>_<ts>.zip`, kept in
  `_local/flu_data_archive.tar.gz` (1.8 GB, about 37,000 zips, also holds unrelated
  Google Flu Trends CSVs). The archive covers issues 201740 through 202631, which is exactly
  the set of legacy issues at or after 201740 (456 issues). Both sides lack 202539 through
  202544, a CDC outage.
- Issues before 201740 (609 issues, 198,813 rows) exist only as legacy table rows, for the
  national, HHS and census geo tiers. HHS regions start at issue 200949, census divisions at
  201611. Each of those issues is a partial snapshot, often a single season. That is safe
  to replay because the versioning system only closes absent rows on patch inserts.
- Lab sheets appear in the archive from issue 201839, matching when the legacy clinical
  and public-health lab tables started. Lab sheets never need pseudo-raw files. The legacy
  `fluview_clinical` and `fluview_public` tables were not copied; the legacy public-labs
  loader had been disabled after CDC added the `A (H5)` column.
- Nearly every issue was pulled 15 to 25 times (legacy cron ran about three times a day
  until the issue advanced); 1,814 (geo tier, issue) pairs have more than one pull. Issue
  202538 has pulls spread across 50 days of the CDC outage. Legacy kept the first
  `release_date` and the last values.
- Only four pre-2017 issues carry two release dates, always adjacent days, and no two
  issues share a `MIN(release_date)`.

## CDC file format across eras (2017 to 2026)

- Every sheet CSV is: line 1 a one-line human preamble, line 2 the CDC header, then data
  rows with `X` for suppressed cells. The lab preambles are quoted paragraphs but stay on a
  single physical line.
- ILINet header has been stable since 2017. Public-health labs gained `A (H5)` around
  issue 202431. The lab zip members are `WHO_NREVSS_*` before 2026 and `ICL_NREVSS_*` after.
- The census geo tier's `REGION TYPE` is `Census Regions` and `REGION` is a division name,
  not a number. National rows carry `REGION` = `X`.
- Header cells and some values carry stray trailing spaces (`Season 2023-24 `).
- The public-labs state geo tier carries American Samoa (9,596 archive rows), Guam and the
  Northern Mariana Islands. Legacy published `as` and `gu`.

## Validation against legacy (2026-08-26)

A coworker's cell-level diff at issue 202632 had zero unexplained cells and we reproduced
it. The one value-level difference is legacy `ny` sitting about 4 patients per week above
`nyc + ny_minus_nyc`. Root cause is CDC's own hierarchy: HHS region 9 and census division
9 carry exactly six providers of Pacific-territory volume that no state row attributes,
and legacy's least-squares imputation smeared that into `ny`. The summed value this
pipeline publishes is the defensible one.

Other known differences:

- Legacy dropped an ILINet row when unweighted ILI was `X` and a lab row when total
  specimens was `X`. This pipeline keeps every non-null cell, so it publishes more rows.
- Eight states are suppressed, not absent, from issue 202539 on: AK, CT, HI, NYC, OK, OR,
  SD, UT.
- Legacy's pre-2017w40 synthetic state geo tier (`fluview_imputed`) has no counterpart here.
  Historical comparisons must run per issue, not on the flat latest table.

A one-off analysis of CDC's internal consistency (national versus sum of regions) over
the archive lives outside the repo in `_local/tools/fluview_source_quality.py`. When
comparing, filter residuals to weeks where every member reported, otherwise suppression
at the reporting frontier dominates.

## Legacy replay

Two tools turn the legacy material into files in the live S3 layout, with the issue added
to the name (`fluview/<YYYYMMDD>/<sheet>_<tier>_<issue>_<ts>.csv.gz`; live files omit the
issue):

- `tools/legacy_data/fluview_archive_to_raw.py` unpacks the archive zips. By default it
  keeps the last pull per issue that has all four geo tiers, which reproduces legacy's final
  state with about one fifteenth of the runs. `--all-pulls` replays every pull as its own
  version.
- `tools/legacy_data/fluview_to_pseudo_raw.py` rebuilds ILINet sheets for issues before
  201740 from the legacy table, national, HHS and census geo tiers only. `source_date` is the
  issue's earliest legacy `release_date`. Census divisions are written as numbers.

`fluview_backfill_asset` lists the `fluview/` prefix, groups files by pull timestamp, and
emits the three sheet assets from one task instance per pull, so the pipeline runs once per
issue in issue order through the run queue. Lab assets for issues before 201839 carry
empty key lists; the pipeline creates empty raw tables for them.

Remaining steps: run both tools for real, upload the output to the production bucket,
run the backfill, compare per issue against legacy, then cut over. Before publishing,
check whether cast-api validates `geo_value` against a list that lacks `as` and `gu`.

## Decisions (2026-09-02)

- Replay policy is last pull per issue. Replaying repeated pulls would add versions and
  `pipeline_runs` rows without changing the final state, and was judged not worth the
  run count for now.
- S3 stores CDC's geo-tier zips verbatim; the pipeline owns every transformation. This
  matches the rest of the repo and gives the live feed, the legacy archive and the
  pre-2017 pseudo-raw files one artifact type. The COPY-ready alternative (reshape in the
  asset step so the stock `S3ToPostgresOperator` can load) was rejected because it makes
  S3 hold derived files and pushes reshaping into the replay tools. Not yet implemented;
  the plan is below.
- The work is a stack of small atomic commits so each piece can be moved or shelved on
  its own.

## Zip storage plan

The asset DAG writes each geo tier's zip to `fluview/<YYYYMMDD>/<tier>_<ts>.zip` and one
asset, `fluview/pull`, carries the four keys; the three sheet assets go away because every
sheet would carry the same list. The pull step opens each zip, picks the sheet member by
name suffix (lab members are `WHO_NREVSS_*` before 2026 and `ICL_NREVSS_*` after) and runs
the existing header-driven reshape. A zip without a lab member yields the header-only raw
table that old issues already produce. With one asset there is no reason for a task per
sheet: pull, normalize, reconstruct_ny and melt each become one task that loops over the
`SHEETS` registry, so the DAG has four transform tasks instead of twelve and the config
task carries one key list instead of three. Versioning stays one task group per sheet,
because the shared group holds its own queue sensor keyed on the version table and the
three tables must keep versioning independently. The backfill DAG groups four zips per
pull instead of twelve CSVs and no longer needs the national ILINet file as a
representative name.
`fluview_archive_to_raw.py` stops unzipping: it keeps the last complete pull per issue,
renames each zip into the live layout with the issue folded in, and uploads.
`fluview_to_pseudo_raw.py` wraps each rebuilt CSV in a zip whose only member is
`ILINet.csv`. Tests cover only `reshape_sheet`, so no fixtures change.

## Deferred ideas

Recorded so they are not lost. None is needed for the migration.

- **One DAG run per sheet.** The three sheets already version independently, so the only
  coupling is the shared run and the config task. Splitting would let a lab header change
  fail only the lab delivery while ILINet, the flagship, still lands. Header-driven
  mapping removes most of the header risk, so this stays deferred.
- **Replay every pull.** Capturing intra-week CDC revisions as separate versions is
  possible with the extractor's `--all-pulls` flag, at about fifteen times the run count.
