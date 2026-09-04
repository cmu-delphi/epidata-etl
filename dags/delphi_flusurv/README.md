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
  key's `source_date` and the versioning system's `report_ts_nominal`.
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

## Legacy replay

GRASP has no snapshot history, so the versioned history before the cutover is
built from the legacy `epidata.flusurv` table.

1. `uv run python tools/legacy_data/copy_flusurv.py` copies the table into
   `tools/legacy_data/data/duckfile.db` (needs the `EPIDATA_PROD_*` env vars).
2. `uv run python tools/legacy_data/flusurv_to_pseudo_raw.py` writes one gzipped
   CSV per legacy issue, shaped exactly like a live asset file, under
   `_local/bucket_merge/flusurv/<YYYYMMDD>/grasp_<YYYYMMDD>T000000.csv.gz`.
   `--dry-run` prints the plan.
3. `uv run tools/etl_utils.py s3-sync _local/bucket_merge/flusurv <profile>:flusurv/ --no-dry-run`
   uploads them next to the live files.
4. Run `flusurv_backfill_asset` over the date range.

Replay rules the tool applies:

- `source_date` is the issue's earliest `release_date`, Delphi's fetch date.
  Legacy did not store CDC's load date, so this is the closest proxy;
  pre-cutover versions are stamped a few days after CDC's load.
- Issues sharing a `source_date` fold into one file, highest issue winning.
  This happens for issues 201017 and 201117, a 2017-02-07 re-fetch mislabelled
  by the 2017 rewrite.
- Issues through 202632 (the last legacy pull, 2026-08-14) are replayed; the
  live asset takes over after.
- Location `all` (31 rows from one 2019 issue, not a catchment) is dropped.
- Rows where every rate is NULL (future weeks of the in-progress season) are
  dropped. NULL cells are never inserted into the long table, so a stratum
  absent from one pull never closes an earlier value.

The full replay was verified exact against the legacy table on 2026-09-01:
current values, version rows and as-of values all matched.

## Known differences from legacy

- `report_ts_nominal` is CDC's `loaddatetime`; legacy's `issue` was the epiweek
  of that date and its `release_date` was Delphi's fetch date.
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
