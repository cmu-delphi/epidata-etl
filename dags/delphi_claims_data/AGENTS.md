# delphi_claims_data

Ingests the vendor's aggregated claims drops from SFTP (`ftp.delphi.cmu.edu`, connection `ftp_delphi_default`) into two versioned tables in `claims_data_versioned`: `inpatient_adm` (hospital admissions) and `outpatient_ov` (doctor visits).
Each `.csv.gz` file is one source at one pull time; the vendor drops both sources about twice a day.
Missing drops are normal and need no action.
The oldest file on the server is from 2020-05-29.

## Files

| file                           | role                                                                                                                         |
|--------------------------------|------------------------------------------------------------------------------------------------------------------------------|
| `claims_asset.py`              | One scheduled asset DAG per source. Scans recent files, skips ones already loaded, emits one asset event per new file.       |
| `claims_backfill_asset.py`     | Manual backfill over a `start_date`/`end_date` range. Emits one event per file, in time order, one at a time.                 |
| `claims_pipeline.py`           | Consumes the asset events: loads the raw file, normalizes, geomaps, smooths, censors, then runs `make_versioning_tasks`.      |
| `claims_*_nowcast.py`          | Nowcast DAGs per source, plus the shared nowcast backfill in `claims_outpatient_nowcast.py`.                                  |
| `utils/claims_tasks.py`        | Task bodies for the pipeline, plus the SFTP scan, the ingest-ledger dedupe and the freshness check.                          |
| `utils/claims_utils.py`        | `parse_claims_ftp_filename`: filename to source, chunk and pull time.                                                         |
| `utils/constants.py`           | Schemas, signal lists, nowcast configs, `IGNORED_FILES`.                                                                     |
| `docs/ingest_dedupe.md`        | How the scheduled scan decides a file is already loaded.                                                                     |

## Vendor filenames

`parse_claims_ftp_filename` handles every format the vendor has used, and the formats changed over time:

- an optional chunk number: `EDI_AGG_INPATIENT_1_05292020_0251CDT.csv.gz`
- `MMDDYYYY` or `YYYYMMDD` dates, told apart by whether the first four digits are a plausible year
- with or without the `_` between date and time: `EDI_AGG_INPATIENT_060620260000CDT.csv.gz`
- `CDT` stamps, read as `America/Chicago`; `report_ts_nominal` is stored in UTC (see `docs/REPORT_TIME.md`)

Files that are not `.csv.gz` (for example `SampleFile.txt`) are ignored.
Files that break the CSV parser go in `IGNORED_FILES` with a reason.

## Backfills

- Backfills must run oldest to newest (see `docs/BACKFILL_ORDERING.md`).
  A file older than data already in the versioned table takes the slow patch path, and backfills defer the index that path needs (`init_versioning_with_indices=False`), so each such file can take tens of minutes.
  To add earlier history, clear the tables and start the backfill from the earliest date instead.
- `create_asset_events` waits for a free `versioning.run_queue` slot per source before it emits.
  A run that fails before `dequeue_run` keeps its slot for `STALE_QUEUE_ENTRY_HOURS` (24h), and the whole backfill waits behind it.
  Use the `clear_run_queue` utility DAG to free it.
- A killed ingest can leave a `pipeline_runs` row with `finished_at IS NULL`; `sweep_unfinished_pipeline_runs` removes those.
