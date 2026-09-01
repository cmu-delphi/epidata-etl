# FluSurv: upstream source and legacy data notes

Findings from investigating the legacy acquisition code
(`delphi-epidata/src/acquisition/flusurv/`) and the production `epidata.flusurv`
table, 2026-08-31. Background for the Airflow port in this directory.

## Upstream source (CDC GRASP Flu3)

FluSurv-NET data comes from the same CDC GRASP backend as FluView, but a
different generation of it. Despite the legacy docstring calling it "browser
emulation", it is a plain `requests.post` to the dashboard's internal AJAX
endpoint — no cookies, session, or tokens:

- Single endpoint for everything:
  `POST https://gis.cdc.gov/GRASP/Flu3/PostPhase03DataTool`
  - Metadata: payload `{"appversion": "Public", "key": "", "injson": []}` —
    returns the dashboard bootstrap object (`catchments`, `seasons`,
    `master_lookup`, `mmwr` week table, `loaddatetime`, ...).
  - Data: payload `{"appversion": "Public", "key": "getdata", "injson":
    [{networkid, catchmentid, seasonid}, ...]}` — one request per location,
    seasons batched. Returns `{"default_data": [{networkid, catchmentid,
    seasonid, ageid, sexid, raceid, flutype, rate, weeklyrate, mmwrid}, ...]}`.
    "No data" comes back as `{"default_data": {"response": "No Data"}}`.
- HTTP 500s are routine; the legacy client retries twice with backoff and
  treats them as expected server behavior.
- Only `weeklyrate` is used; the cumulative `rate` is discarded.

### Comparison with FluView acquisition

| | fluview (Flu2) | flusurv (Flu3) |
|---|---|---|
| Endpoint | `POST /grasp/flu2/PostPhase02DataDownload` → zip of CSVs | `POST /GRASP/Flu3/PostPhase03DataTool` → JSON |
| Batching | 1 request per geo tier (nat/hhs/census/state) | 1 request per location |
| Parsing | csv sheets by name | integer-id demux (ageid/sexid/raceid/flutype → column) |
| Robustness | fail-fast; replayable from saved zip | 500s retried as normal; nothing persisted, no replay |

The real fragility is payload schema drift, not scraping:

- Strata are opaque integer ids whose meanings have changed. `ageid 6`
  ("overall") was retired and now hard-errors in the legacy client. A
  hand-maintained `ID_TO_LABEL_MAP` + `EXPECTED_GROUPS` in
  `constants.py` must stay in lockstep with the DB columns; unknown ids are
  warned and dropped.
- The time axis is `mmwrid`, converted to epiweek by a hardcoded offset
  anchored at 2003-09-28. The metadata response includes a full
  `mmwr → yearweek` lookup table that could replace this.
- The API had a full format break around 2023 (old
  `GetPhase03InitApp` / positional-array responses → current format); the
  `reference/` files in the legacy repo document both generations.
- `issue` is one global value per pull, derived from the dashboard's
  `loaddatetime` — not per record. There is no way to tell which values a
  given publish actually changed.
- Location names: CDC catchment names are mapped to short codes
  (`network_all`/`network_eip`/`network_ihsp`, state USPS abbreviations,
  `NY_albany`/`NY_rochester`) via a `delphi_utils.GeoMapper` crosswalk plus
  hardcoded exceptions.

## Legacy table: `epidata.flusurv`

Snapshot pulled 2026-08-31 into `tools/legacy_data/data/duckfile.db`
(table `flusurv`) via `tools/legacy_data/copy_flusurv.py`.

### Schema

One flat table, `UNIQUE KEY (issue, epiweek, location)`:

- `id, release_date, issue, epiweek, location, lag, season`
- 28 nullable `rate_*` double columns (DDL declares 32), one per stratum:
  `rate_overall`; legacy ages `rate_age_0..7` (0-4, 5-17, 18-49, 50-64, 65+,
  65-74, 75-84, 85+); newer buckets `18t29, 30t39, 40t49, 5t11, 12t17, lt18,
  gte18, 1t4, gte75, 0tlt1`; race `white, black, hisp, asian, natamer`; sex
  `male, female`; flu type `a, b`.

The signal is the weekly laboratory-confirmed influenza hospitalization rate
per 100k. `release_date` is Delphi's fetch date (unlike fluview, where it is
CDC's publication date). Legacy upsert semantics coalesce: new NULLs never
erase previously stored values; fluview overwrites unconditionally.

### Contents (as of 2026-08-31)

- 245,137 rows; epiweeks 200340–202639; weekly resolution (weeks 1–53).
- 24 locations — FluSurv-NET catchments, not standard geo_types: 3 network
  aggregates (`network_all`, `network_eip`, `network_ihsp`) plus state-level
  catchments (EIP: CA CO CT GA MD MN NM OR TN, `NY_albany`, `NY_rochester`;
  IHSP: ID IA MI OH OK RI SD UT; later NC). Some are dead (ID/OK/SD ended
  ~2011, RI ~2013). A stray `all` location has 31 rows from 2018-19.
- Column sparsity: legacy age buckets populated on ~238k rows; new
  age/race/sex/flutype strata only on ~24-27k rows (they arrived with the
  2023 API rewrite).

### Versioning and posting cadence

422 distinct issues:

- Weekly pulls 2012-11 → 2020-11 (~50 issues/yr, ~510-530 rows each covering
  the trailing 52 weeks).
- One straggler at issue 202111, then a 4-year outage (2021–2025).
- Restart at issue 202538 (released 2025-11-03): bulk backfill of 11,212 rows
  across 23 locations (hence max lag = 1146 weeks).
- Weekly again since 2026-02, ~900 rows/issue rewriting the whole current
  season (202540–202639) each week.

Versions per (location, epiweek): median 3 overall, ~28 for the current
season — every in-season week is re-issued weekly for about a year, then
freezes. Pre-2012 epiweeks have only 1-2 versions (whatever post-2012 pulls
captured).

## Schema drift triage (2026-09-01)

What the legacy record shows, sorted by whether it needs action.

**Already absorbed, nothing to do.** The ageid 6 → 0 remap and the id-to-column
mapping are baked into the legacy column names; the 2023 API format break
leaves no trace in stored data; `season` is NULL on every pre-2025 row and is
dropped at normalize anyway.

**CDC's doing, documentation only.**

- Strata arrive over time. `rate_age_5..7` (65-74, 75-84, 85+) start at issue
  201912. Every newer age, race, sex and flu-type column starts at issue 202538
  (the Nov 2025 bulk load), written retroactively back to 2005w40 or 2009w40.
- The `network_*` aggregates are computed by CDC over a changing site roster
  (see the geo section of INDICATOR_ANALYSIS_SUMMARY.md). Not our aggregation,
  so nothing to drop; published as-is.
- Revisions: ~7% of re-issued cells change value (14% for `rate_overall`). The
  202538 load revised ~40% of pre-2022 cells by 0.02-0.46 per 100k; the 2024-25
  season shifted ~3-6% downward across all strata per site in mid-2026. Both
  look like population-denominator updates.

**Legacy artifacts handled in the replay script.**

- Location `all`: 31 rows from one 2019 issue, not a catchment. Dropped.
- Issues 201017 and 201117 are a 2017-02-07 re-fetch mislabelled by the 2017
  rewrite; they fold into one file by release date.
- `rate_overall` is NULL in issue 202538 for 12 sites over 2003w40-2009w17 while
  the age columns are present. Legacy's "latest issue" therefore shows NULL
  there; the new table keeps the 2017-era value because NULL cells are never
  inserted. Expected divergence in any legacy-vs-new comparison.
- ~5.5k rows in 2025-26 issues have every rate NULL (future weeks of the
  in-progress season). Filtered out.

## Legacy replay

`tools/legacy_data/flusurv_to_pseudo_raw.py` turns `epidata.flusurv` (DuckDB
copy in `tools/legacy_data/data/duckfile.db`) into one gzipped CSV per legacy
issue, shaped exactly like a live asset file, under
`_local/bucket_merge/flusurv/{YYYYMMDD}/grasp_{YYYYMMDD}T000000.csv.gz`:

- `source_date` = MIN(`release_date`) of the issue (Delphi's fetch date, the
  closest proxy for CDC's load date, which legacy did not store). Issues that
  share a `source_date` fold into one file, highest issue winning collisions.
- Cutover: issues through 202632 (the last legacy pull, 2026-08-14) are replayed; the live asset takes over after.
- 421 files, 239,533 rows, 2012-11-02 .. 2026-08-14.

Upload with `uv run tools/etl_utils.py s3-sync _local/bucket_merge/flusurv
<profile>:flusurv/ --no-dry-run`, then run `flusurv_backfill_asset` over the
date range.

## First live run vs legacy (2026-09-01)

The first local asset → pipeline run (window 2024-10-05 .. 2026-08-22, 35,276
rows) was diffed cell-by-cell against legacy's latest value per cell: 82% equal,
and every difference explained. North Carolina was missing because the state
map only listed historical catchments (fixed: it now covers every state). The
rest were CDC revisions between legacy's Aug 14 fetch and the Aug 28 load, plus
two new weeks.

## Replay verification (2026-09-01, local stack)

All 421 files replayed through `flusurv_backfill_asset` in source_date order and
the result was checked against the legacy table three ways. Every check was
exact:

| Check | Legacy | New |
|---|---|---|
| Current value per (signal, site, week) | 290,524 cells | 290,524 equal, 0 differ, 0 extra either side |
| Version rows (cells whose value differs from the cell's previous value) | 443,851 | 443,851 |
| As-of: each legacy (issue, cell) value equals the new value as of that issue's source_date | 2,120,666 | 2,120,666 equal, 0 missing, 0 mismatch |

Nine legacy issues produced no version rows because CDC republished unchanged
data those weeks (late Nov 2013, Dec 2015); the legacy record agrees they
carried zero new or changed cells.

## TODO

- Add `rate_flu_a_h1n1pdm09` and `rate_flu_a_h3n2`: GRASP now publishes
  Flutype valueids 81 (A(H1N1)pdm09) and 83 (A(H3N2)), ~510 observations each
  per pull. Both the legacy client and this pipeline currently log and skip
  them.
