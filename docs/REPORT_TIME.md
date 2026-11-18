# Report time

The timestamps the versioning system records, where each comes from, and what
cast-api users see.

## Design

Every raw file's S3 key carries a folder date and a UTC stamp:

```
nssp/20260417/socrata_20260417T161052.csv.gz
     ^^^^^^^^         ^^^^^^^^^^^^^^^
    folder date        stamp (UTC)
```

The asset stamps the key when it pulls the file, with `pendulum.now("UTC")`.
The pipeline reads both timestamps it versions on back out of the key, so a
backfill or rebuild writes the same values the live run wrote.

| Name | Column | Meaning | Source |
|---|---|---|---|
| Version time | `report_ts_nominal` | The SCD2 version key. Served by cast-api as `report_time` | `nominal_ts_from_key`: the stamp, or 23:59:59 on the folder date for a [late file](#late-files) |
| Delphi time | `report_ts_actual` | When Delphi pulled the file. Internal audit only | `queue_ts_from_key`: the stamp |
| Pipeline run time | `pipeline_runs.started_at`, `finished_at` | When a run started and committed its ingest | Wall clock in UTC, see [below](#pipeline-run-time) |

Both key functions are in `dags/common/core/queue_ts.py`. Every pipeline that
reads raw S3 files uses them. Claims is the one exception (see
[Claims](#claims)). All `report_ts_*` columns are `TIMESTAMP WITHOUT TIME ZONE`
holding UTC.

Each pull is its own version, including same-day pulls. `run_queue` orders
runs by the stamp too, so files ingest in pull order. The asset side enqueues
under `queue_key` and the pipeline side checks `raw_file_name`. Both are the
same key, so neither side passes a separate timestamp.

Ingesting a key a second time collides with its own version
(`update_exact_match` in `ingest-enrich.sql`) and overwrites it in place. The
audit table keeps the old values.

### Late files

A late file is one stamped after its folder date, for example a source's
release that we pulled days later, or a corrected file filed under the day it
corrects. `nominal_ts_from_key` versions it at the end of its folder day:

| Stamp | `report_ts_nominal` |
|---|---|
| On the folder date | The stamp |
| After the folder date | 23:59:59 on the folder date |
| Before the folder date | Error |

`report_ts_actual` keeps the real stamp. A query by date sees a late file as
part of its folder day.

Several late files in one folder share the 23:59:59 nominal, so they collide:
the last one ingested overwrites the others in place, per row, and the earlier
values survive only in the audit table. For example:

```
nhsn/20250117/main_20250117T120112.parquet  -> 2025-01-17 12:01:12
nhsn/20250117/main_20250118T150000.csv.gz   -> 2025-01-17 23:59:59
nhsn/20250117/main_20250120T150000.csv.gz   -> 2025-01-17 23:59:59
```

A late file whose stamp is later than the next folder's pull ingests after it.
Its nominal is older than one already recorded, so it goes in as a patch that
splits the existing interval, and `run_versioning_ingest` logs an out-of-order
warning.

## What each asset puts in the key

| DAG | Folder date | Stamp |
|---|---|---|
| Most DAGs (`make_asset_result`, `helper_functions.py`) | Pull date | Pull time |
| fluview (`fluview_asset.py`) | Date of the stamp | Pull time at the sensor poke, shared by all four geo tier zips |
| flusurv | GRASP `loaddatetime` | Pull time. A pull on a later day is a late file |
| nickel | Vendor SFTP directory name. The lake prefix is `nickel/` | Pull time |
| vha_respiratory | Upload date | Upload time. The filename leads with the VHA reference date (`{ref}_{stamp}`) |
| quartz (`quartz_stash_client.py`) | Stash drop folder | The drop time, read as UTC, not our pull time |

Quartz's drop folders are UTC: hour 08 shows up every April to October and
never December to February, so the folder records a fixed US local time in UTC.

Legacy files loaded by archive tools carry the source's own publish time where
one exists (GitHub commit time for nssp's github archive and pophive, Socrata
`rowsUpdatedAt` for nhsn), and otherwise a fixed time of day near the source's
usual release. See [Fixing raw file timestamps](#fixing-raw-file-timestamps).

Assets pass datetimes to pipelines through the asset event's `extra`, which must
be JSON. `ensure_dag_params` (`helper_functions.py`), which every asset calls
before emitting, turns aware datetimes into UTC ISO strings with a `Z` suffix.
Fluview's pull asset skips it and emits only S3 keys.

## Pipeline notes

- **fluview.** The pipeline versions all three sheet tables on the first
  key's stamp.
- **nhsn.** Main and prelim share one version table, `main`. The nowcast
  backfill takes its report dates from `report_ts_nominal_start::date`.
- **nssp.** github and socrata files share one version table, `main`, so a
  same-day github pull and socrata pull are two versions, in stamp order.
- **nwss.** Every pathogen's files write to `main` and `aux_data`. Both keys
  include `pcr_target`, so a covid and a flu pull on the same day touch
  different rows.
- **nchs_mortality.** One version table, `main`, shared by the legacy
  `nchs_from_v4` snapshots and the socrata `main` files.
- **vha_respiratory.** A run that merges several files must pass a
  `raw_file_name` whose stamp is the one to version on.

### Claims

Claims has no raw S3 file. It versions on the vendor's delivery time in the
filename. For `EDI_AGG_INPATIENT_20201125_1451CDT.csv.gz`:

1. `parse_claims_ftp_filename` (`claims_utils.py`) parses it as
   `2020-11-25 14:51` in `America/Chicago`.
2. `add_asset_metadata` (`claims_asset.py`) sets `report_date` to that zoned
   datetime, and `ensure_dag_params` turns it into `"2020-11-25T20:51:00Z"`.
3. `claims_pipeline` passes that string as `report_ts_nominal`.
4. The versioning SQL casts it to `timestamp`, giving `2020-11-25 20:51:00`.

`source_timestamp_key` carries the same time for `run_queue` and
`report_ts_actual`.

## Fixing raw file timestamps

Every stamp in a raw key must be a real UTC time, since it is the version key.
When a file's stamp is wrong, fix the key in S3 with a manifest rather than
special-casing it in parsing code. A pipeline whose keys change has to be
rebuilt from scratch.

`tools/raw_fixes/README.md` has the procedure, the manifests applied so far,
and why each source's made-up stamps got the time they did.

## Pipeline run time

- **`started_at`.** `ingest-setup.sql` writes `now() AT TIME ZONE 'UTC'` when it
  inserts the `pipeline_runs` row, in its own short transaction.
- **`finished_at`.** `run_versioning_ingest` writes
  `clock_timestamp() AT TIME ZONE 'UTC'` in the transaction that commits the
  data, so a run never reads as finished before its rows are visible. NULL
  means the run is in flight or died before committing. The
  `sweep_unfinished_pipeline_runs` DAG deletes old unfinished runs that no
  versioned row references.

Every ingest inserts a new `pipeline_runs` row, and a versioned row's
`pipeline_run_id` points at the latest run that wrote it. For a live run both
times are minutes to hours after Delphi time. For a backfill they fall on the
day of the backfill. cast-api uses `MAX(finished_at)` per DAG to invalidate its
metadata cache.

## What cast-api users see

cast-api serves `report_ts_nominal` as `report_time`, a UTC instant, and
doesn't expose `report_ts_actual`. It serves a stored midnight as noon UTC
(cast-api's `docs/time-filters.md`, "Noon serving"), which only matters for
rows written before the move to key stamps.

## Why the key stamp

Each pull versions at the time we had it, so same-day pulls are separate
versions and an "as of" query at a given time sees only the pulls made by
then. The exception is a late file: it stays on its folder day at 23:59:59, so
a file filed under D but pulled on D+3 shows up in an "as of D+1" query, as
legacy epidata `issue` did. The earlier design versioned every file at
midnight on its folder date, which also collapsed same-day pulls into one
version.

## Open questions

- **Claims' `CDT` suffix.** Filenames say `CDT` year-round, but
  `America/Chicago` applies CST in winter, so winter stamps may be an hour off.
- **Claims' `report_date` handling.** `normalize_claims` and
  `shrink_melted_table` (`claims_tasks.py`) call
  `report_date.format("YYYY-MM-DD")`, but `report_date` arrives as a string, so
  `str.format` returns the full `2020-11-25T20:51:00Z` unchanged. The SQL works
  only because Postgres casts it to the date `2020-11-25`. A plain date parse
  would make that explicit.
