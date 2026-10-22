# Claims ingest lookback and dedupe

The regular asset DAGs (`claims_data_<source>_asset`, one per source) scan the
FTP for files dated within `lookback_days` (default 7) of the run and emit
events only for deliveries not yet recorded in the versioning ledger. Late
deliveries and missed runs then self-heal without a manual backfill.

## How "already loaded" is decided

`_query_ingest_ledger` (in `utils/claims_tasks.py`) unions two sources, both
keyed by `source_timestamp_key`:

- `versioning.pipeline_runs.raw_file_name`. The claims pipeline passes
  `source_timestamp_key` as `raw_file_name`, so the match is exact.
- `versioning.run_queue.queue_key`, restricted to entries newer than
  `STALE_QUEUE_ENTRY_HOURS`, which covers deliveries enqueued or in flight.
  Without this, a run still processing yesterday's file would be re-emitted. The
  queue insert is `ON CONFLICT DO NOTHING`, so the duplicate would not block. It
  would just run the pipeline twice.

## Sharp edges, known and accepted

- **`pipeline_runs` records "ingest started", not "completed".** `ingest-setup.sql`
  inserts the row at the start of versioning, in a separate transaction from the
  ingest. A pipeline that dies mid-versioning leaves a ledger row behind, so the
  lookback will NOT re-emit that file. Recover failed runs by clearing and
  retrying the Airflow run. A self-cleaning versioning error procedure would
  fix this properly.
- **Stale ledger after `drop_versioning_tables`.** Dropping the versioned tables
  leaves `pipeline_runs` behind, and the dedupe then suppresses re-ingestion of
  everything in the window. Clear the stale `pipeline_runs` rows after a table
  reset, and leave `skip_already_loaded` off for the backfill that repopulates
  the table.
- **Dequeue-to-ledger gap.** Between a run being popped off `run_queue` and its
  `pipeline_runs` row existing, a concurrent scan can re-emit. Versioning is
  idempotent for a repeated `report_ts_nominal`, so the worst case is a wasted
  zero-update run.
- **If the ledger is wiped**, the worst case is re-ingesting `lookback_days` of
  files: idempotent, correct, wasteful. That bounded cost is why the window stays
  at 7 days rather than unbounded. The FTP listing is always a full directory
  scan, so the window is purely a filter.

## Windowing semantics on regular runs

`select_new_files` passes ledger history into the order flags. Monthly-snapshot
windowing (`monthly_snapshots=True`) is judged against the months already in
`pipeline_runs` for each source, and the unconditional full scan of a run's first
file (`first_entry_full_scan`) is off. A normal one-file daily run therefore uses
the `time_window_days` window (60 days by default) unless it really is the first
drop of its calendar month.

Backfill keeps the older per-run semantics: the flags reference only the run's
own file list, and the range's first file always scans full history. That is the
right behavior when repopulating a fresh table, where the ledger cannot be
trusted.

`pipeline_runs.report_ts_nominal` holds the delivery time in UTC, not the
Chicago time in the filename: `ensure_dag_params` converts the zoned datetime to
a UTC string before the asset event is emitted (see `docs/REPORT_TIME.md`). Ledger months are therefore
UTC months.

## "Nothing new" is a skip, not an error

`scan_ftp_files` returns an empty list without error, and `select_new_files`
raises `AirflowSkipException` when everything is deduped away. The separate
`freshness_check` task alerts on missing deliveries: it fails when a source has
no scanned file newer than `freshness_max_age_days` (default 3, which must be
smaller than `lookback_days` to be meaningful).

Latency note: the old scan task retried for up to 4 hours waiting for the day's
drop, so a delivery landing shortly after 22:00 UTC was ingested the same
evening. With skip semantics, a post-22:00 delivery waits for the next day's run.
If that latency matters, move the schedule to twice daily (see the TODO in
`utils/constants.py`).

## Backfill opt-in

`claims_data_backfill_asset` exposes `skip_already_loaded` (default False).
Turning it on lets a backfill range have sloppy edges, because already-ingested
files are dropped instead of double-ingested. Leave it off after
`drop_versioning_tables`, per the stale-ledger edge above.
