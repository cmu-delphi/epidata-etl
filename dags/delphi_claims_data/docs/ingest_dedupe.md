# Claims ingest lookback + dedupe

The regular asset DAGs (`claims_data_<source>_asset`, one per source) scan the FTP for files dated
within `lookback_days` (default 7) of the run and emits events only for
deliveries not yet recorded in the versioning ledger. This makes late
deliveries and missed runs self-heal without a manual backfill, replacing the
old fixed 24-hour window keyed to the 22:00 UTC schedule.

## How "already loaded" is decided

`_query_ingest_ledger` (in `utils/claims_tasks.py`) unions two sources, both
keyed by `source_timestamp_key`:

- `versioning.pipeline_runs.raw_file_name` — the claims pipeline passes
  `source_timestamp_key` as `raw_file_name`, so the match is exact.
- `versioning.run_queue.queue_key` (non-stale, `< STALE_QUEUE_ENTRY_HOURS`) —
  deliveries enqueued or in-flight. Without this, a run still processing
  yesterday's file would be re-emitted: the queue insert is
  `ON CONFLICT DO NOTHING`, so the duplicate would not block, it would just run
  the pipeline twice.

## Sharp edges (known and accepted)

- **`pipeline_runs` records "ingest started", not "completed".** The row is
  inserted by `ingest-setup.sql` at the start of versioning, in a separate
  transaction from the ingest. A pipeline that dies mid-versioning leaves a
  ledger row, so the lookback will NOT re-emit that file. Failed runs are
  recovered by clearing/retrying the Airflow run, same as before. A
  self-cleaning versioning error procedure is a possible future fix.
- **Stale ledger after `drop_versioning_tables`.** Dropping versioned tables
  leaves `pipeline_runs` behind; the dedupe would then suppress re-ingestion of
  everything in the window. Clean out the stale `pipeline_runs` rows after a
  table reset, and leave `skip_already_loaded` off for the backfill that
  repopulates the table.
- **Dequeue-to-ledger gap.** Between a run being popped off `run_queue` and its
  `pipeline_runs` row existing there is a tiny window where a concurrent scan
  could re-emit; versioning is idempotent for a repeated `report_ts_nominal`,
  so worst case is a wasted zero-update run.
- **If the ledger is wiped**, the worst case is re-ingesting `lookback_days` of
  files — idempotent, correct, wasteful. This bounded blast radius is why the
  window stays at 7 days rather than unbounded (the FTP listing itself is
  always a full directory scan; the window is purely a filter).

## Windowing semantics on regular runs

`select_new_files` passes ledger history into the order flags: monthly-snapshot
windowing (`monthly_snapshots=True`) is judged against the months already in
`pipeline_runs` for each source, and the unconditional full scan of a run's
first file (`first_entry_full_scan`) is disabled. So a normal one-file daily
run uses the 365-day window unless it is genuinely the first drop of its
calendar month. Backfill keeps the old per-run semantics: the flags reference
only the run's own file list, and the range's first file always scans full
history — correct when repopulating a fresh table, where the ledger can't be
trusted.

Months are compared in report_ts_nominal wall time (the file's original
timezone, usually America/Chicago), matching how `pipeline_runs` stores it.

## "Nothing new" is a skip, not an error

`scan_ftp_files` returns an empty list without error and `select_new_files`
raises `AirflowSkipException` when everything is deduped away. Missing
deliveries are alerted by the separate `freshness_check` task, which fails when
a source has no scanned file newer than `freshness_max_age_days` (default 3;
must be smaller than `lookback_days` to be meaningful).

Latency note: the old scan task retried for up to 4 hours waiting for the
day's drop, so a delivery landing shortly after 22:00 UTC was ingested the same
evening. With skip semantics a post-22:00 delivery is picked up the next day's
run instead. If that latency matters, move the schedule to twice daily (see the
TODO in `utils/constants.py`).

## Backfill opt-in

`claims_data_backfill_asset` exposes `skip_already_loaded` (default False).
Turning it on lets a backfill range have sloppy edges — already-ingested files
are dropped instead of double-ingested. Leave it off after
`drop_versioning_tables` (see stale-ledger edge above).
