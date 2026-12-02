# FluSurv-NET

Airflow port of the legacy `delphi-epidata/src/acquisition/flusurv` acquisition.
This file describes the port as it stands: the upstream API, the DAGs and their
S3 layout, and how the legacy history was replayed. The design decisions (what
to publish, geo handling, naming, processing order) live in
`INDICATOR_ANALYSIS_SUMMARY.md`.

- Legacy source: [delphi-epidata/src/acquisition/flusurv](https://github.com/cmu-delphi/delphi-epidata/tree/dev/src/acquisition/flusurv).
- Upstream: CDC's GRASP Flu3 dashboard API, described below.

## Upstream source (CDC GRASP Flu3)

FluSurv-NET comes from the same CDC GRASP backend as FluView, one generation
newer. It is a plain JSON POST to the dashboard's internal endpoint, with no
cookies, session or tokens. `utils/grasp_client.py` holds the client.

- Single endpoint: `POST https://gis.cdc.gov/Flu3/PostPhase03DataTool`. CDC
  dropped the `/GRASP/` path segment in 2025/2026; the old path returns 404.
- Metadata: payload `{"appversion": "Public", "key": "", "injson": []}` returns
  the dashboard bootstrap object: `catchments`, `seasons`, `master_lookup`, the
  `mmwr` week table and `loaddatetime`.
- Data: payload `{"appversion": "Public", "key": "getdata", "injson":
  [{networkid, catchmentid, seasonid}, ...]}`, one request per catchment with
  seasons batched. Returns `{"default_data": [{networkid, catchmentid, seasonid,
  ageid, sexid, raceid, flutype, rate, weeklyrate, mmwrid}, ...]}`. An empty
  catchment returns `{"default_data": {"response": "No Data"}}`.
- Only `weeklyrate` is used; the cumulative `rate` is discarded.
- HTTP 500s are routine. Requests go through the shared `http_retry.request`
  helper, which retries transient errors; the sensor treats a still-failing
  call as "no update".

What can break is the payload, not the scraping:

- Strata are opaque integer ids. `ageid 6` ("overall") was retired in favor of
  `0`; a live `ageid 6` is logged and skipped. `ID_TO_LABEL_MAP` and
  `EXPECTED_GROUPS` in `utils/constants.py` must stay in lockstep with the
  long-table signal names. Unknown ids are logged and skipped.
- The time axis is `mmwrid`, converted to an epiweek by a fixed offset anchored
  at mmwrid 2179 = 2003w40. Every pull checks that offset against the metadata's
  own `mmwr` table and fails on a mismatch.
- `loaddatetime` is one global date per pull, not per record. It becomes the S3
  key's folder date. `report_ts_nominal` is the key's pull stamp, or 23:59:59
  on the folder date when the pull came on a later day (docs/REPORT_TIME.md).
- Catchment names map to short codes in `utils/constants.py`: USPS codes for
  states, `NY_albany`/`NY_rochester`, and `network_all`/`network_eip`/
  `network_ihsp` for the "Entire Network" rows. The state map covers every US
  state so a new catchment is ingested rather than skipped.

## Files

- `flusurv_asset.py` (`flusurv_asset_ingestion`): sensor plus pull. Writes one
  gzipped CSV per pull, one row per `(location, epiweek)` with a column per
  `rate_*` signal, to `flusurv/<loaddatetime YYYYMMDD>/grasp_<fetch ts>.csv.gz`.
- `flusurv_pipeline.py` (`flusurv`): S3 to Postgres, normalize, one-statement
  unpivot into the long table, versioning.
- `flusurv_backfill_asset.py` (`flusurv_backfill_asset`): replays archived S3
  files in `source_date` order.
- `include/sql/flusurv/`: `normalize_table.sql` and `insert_long_table.sql`.
- `tools/legacy_data/copy_flusurv.py` and `flusurv_to_pseudo_raw.py`: legacy
  replay, below.
- `_local/flusurv/test_prod_parity.py`: a live spot check of local output
  against the production Epidata API. Needs Postgres with real flusurv data
  and network access, so it lives outside the test suite:
  `uv run pytest -p tests.conftest _local/flusurv/test_prod_parity.py -v`.

## S3 file schema

One gzipped CSV per pull at `flusurv/<loaddatetime YYYYMMDD>/grasp_<fetch ts>.csv.gz`.
The asset DAG has already pivoted the GRASP response, so the file is wide: one
row per `(location, epiweek)` and one column per stratum. Example row from
`flusurv/20260814/grasp_20260814T160000.csv.gz` (17 locations, 45 weeks):

```
location,epiweek,time_value,season,rate_overall,rate_age_0,...,rate_age_7,rate_age_18t29,...,rate_age_0tlt1,rate_race_white,...,rate_race_natamer,rate_sex_male,rate_sex_female,rate_flu_a,rate_flu_b
CA,202541,2025-10-11,2025-26,0.1,0.6,0.2,0.0,0.1,0.3,0.0,0.5,1.3,0.0,0.0,0.0,0.4,0.0,0.3,0.1,0.7,0.7,0.0,0.2,0.0,0.1,0.2,0.0,0.2,0.1,0.1,0.0
```

| Column | Meaning |
|---|---|
| `location` | Catchment code: USPS state code, `NY_albany` / `NY_rochester`, or `network_all` / `network_eip` / `network_ihsp` for CDC's network-wide rollups (Entire Network, Emerging Infections Program, Influenza Hospitalization Surveillance Project). |
| `epiweek` | MMWR week, `YYYYWW`. |
| `time_value` | Week-ending Saturday of `epiweek`. |
| `season` | Season label such as `2025-26`. Blank in files before the 2023 GRASP strata expansion. |
| `rate_overall` | Cumulative lab-confirmed flu hospitalization rate per 100,000 population, all ages. Every other `rate_*` column is the same measure restricted to one stratum. |
| `rate_age_0` .. `rate_age_4` | Legacy age bands 0-4, 5-17, 18-49, 50-64, 65+. |
| `rate_age_5` .. `rate_age_7` | Senior bands 65-74, 75-84, 85+, present from issue 201912. |
| `rate_age_18t29`, `30t39`, `40t49`, `5t11`, `12t17`, `lt18`, `gte18`, `1t4`, `gte75`, `0tlt1` | 2023 age bands. Names read as ranges: `18t29` is 18 to 29, `gte75` is 75 and over, `0tlt1` is under 1 year. |
| `rate_race_white`, `black`, `hisp`, `asian`, `natamer` | White, Black, Hispanic, Asian/Pacific Islander, American Indian/Alaska Native. |
| `rate_sex_male`, `rate_sex_female` | By sex. |
| `rate_flu_a`, `rate_flu_b` | By influenza type. |

Every file carries the full header. Older files leave strata GRASP had not yet
published empty; the 2012 files populate only `rate_overall` and
`rate_age_0..4`. The valueid to column-suffix mapping is `ID_TO_LABEL_MAP` in
`utils/constants.py`.

## Legacy replay

GRASP has no snapshot history, so the versioned history before the cutover is
built from the legacy `epidata.flusurv` table.

1. `uv run python tools/legacy_data/copy_flusurv.py` copies the table into
   `tools/legacy_data/data/duckfile.db` (needs the `EPIDATA_PROD_*` env vars).
2. `uv run python tools/legacy_data/flusurv_to_pseudo_raw.py` writes one gzipped
   CSV per legacy `release_date`, shaped exactly like a live asset file, under
   `_local/prod_bucket_mirror/flusurv/<YYYYMMDD>/grasp_<YYYYMMDD>T000000.csv.gz`.
   `--dry-run` prints the plan. In S3 these stamps are `T160000`, set by
   `tools/raw_fixes/2026-10-13_flusurv_stamps.csv` (docs/REPORT_TIME.md).
3. `uv run tools/etl.py s3 sync _local/prod_bucket_mirror/flusurv <profile>:flusurv/ --no-dry-run`
   uploads them next to the live files.
4. Run `flusurv_backfill_asset` over the date range.

Replay rules the tool applies:

- `source_date` is the row's `release_date`, Delphi's fetch date. Legacy did
  not store CDC's load date, so this is the closest proxy; pre-cutover
  versions are stamped a few days after CDC's load. Five issues (201317,
  201446, 201704, 201807, 202011) were fetched on two dates and become two
  files each; keying by the issue's earliest date instead would publish the
  later rows early, which was the cause of the as-of mismatches found on
  2026-09-17.
- Rows sharing a `source_date` across issues fold into one file, highest issue
  winning on an (epiweek, location) collision. This happens on 2017-02-07,
  where re-fetches labelled 201017, 201117 and 201317 join issue 201704.
- Issues through 202632 (the last legacy pull, 2026-08-14) are replayed; the
  live asset takes over after.
- Location `all` (31 rows from one 2019 issue, not a catchment) is dropped.
- Rows where every rate is NULL (future weeks of the in-progress season) are
  dropped. NULL cells are never inserted into the long table, so a stratum
  absent from one pull never closes an earlier value.

The full replay was verified exact against the legacy table on 2026-09-01:
current values, version rows and as-of values all matched. That as-of check
compared by issue, so it could not see the split-date problem above; an
as-of comparison must key on `release_date`.

## Known differences from legacy

- `report_ts_nominal` falls on CDC's `loaddatetime`; legacy's `issue` was the
  epiweek of that date and its `release_date` was Delphi's fetch date.
- Legacy upserts coalesced, so a NULL never erased a stored value. The long
  table gets the same effect by not inserting NULL cells.
- `rate_overall` is NULL in legacy issue 202538 for 12 sites over
  2003w40-2009w17 while the age columns are present. Legacy's latest view shows
  NULL there; the new table keeps the 2017-era value.
- Strata arrived over time upstream (`rate_age_5..7` from issue 201912, every
  newer age, race, sex and flu-type column from issue 202538, written
  retroactively). The `network_*` aggregates are CDC's own rollups over a
  changing site roster. Both are published as-is.

## TODO

- Add `rate_flu_a_h1n1pdm09` and `rate_flu_a_h3n2`: GRASP now publishes
  Flutype valueids 81 (A(H1N1)pdm09) and 83 (A(H3N2)). Both the legacy client
  and this pipeline currently log and skip them.
