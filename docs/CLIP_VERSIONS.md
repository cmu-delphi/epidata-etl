# Clipping a versioned table

The `clip_versioned_table` utility DAG (`dags/delphi_utility_dags.py`) rolls one
versioned table back to its state before the first run with
`report_ts_nominal >= cutoff`. Then the pipeline's backfill DAG can replay the
raw files from the cutoff onwards. Use it after a code or migration change that
should have applied to data ingested since some date.

The SQL is `include/sql/common/versioning/clip.sql`.

## Procedure

1. Pause the pipeline DAG and its `<pipeline>_backfill_asset` DAG. The clip's
   preflight refuses to run while the pipeline has unfinished ingests or
   `run_queue` entries less than `STALE_QUEUE_ENTRY_HOURS` old, but it cannot
   stop a run that starts after the check.
2. Trigger `clip_versioned_table` with `dag_schema`, `version_table_name`,
   `primary_keys`, `metadata_keys` (the values from the pipeline's
   `utils/constants.py`) and `cutoff`, leaving `dry_run` on. The log shows how
   many rows it would reopen and delete, and the run fails if a guard trips.
3. Trigger it again with `dry_run` off and the confirmation box checked. It
   clips and rebuilds the latest table in one transaction, then runs
   `VACUUM (ANALYZE)` on the table, its audit table and its latest table, and
   rebuilds the metadata tables.
4. Repeat for each versioned table of the pipeline (claims has two).
5. Unpause the pipeline, then rerun the backfill with `start_date` set to the
   cutoff.
6. If the pipeline has nowcasts, rerun `<pipeline>_nowcast_backfill` for the
   clipped dates. Backfills don't trigger nowcasts.

## What it does

For a cutoff `c`, the clipped runs are this table's `pipeline_runs` with
`report_ts_nominal >= c`. Then:

1. **Reopen rows the clipped runs closed** (`start < c <= end`). Closing a
   row only rewrites its `report_ts_nominal_end`, `pipeline_run_id` and
   `report_ts_actual`; the values stay as they were. So the clip sets the end
   back to NULL and takes the other two from the latest finished run with
   `report_ts_nominal <= start`, read from `pipeline_runs`. That is the run
   that wrote the row, except after a pre-cutoff patch or a same-date re-pull,
   where it can be a neighbouring run. Only the row's lineage is off in that
   case; its values and interval are exact. The audit table isn't read.
2. **Delete rows the clipped runs created** (`start >= c`).
3. **Delete the audit rows the clipped runs wrote.**
4. **Delete the clipped `pipeline_runs`.**
5. **Rebuild the latest table** (`latest_<version_table_name>`) from the open
   rows.
   The clipped runs wrote their values to it, and the replay only overwrites keys whose values it changes.
   A key that only a clipped run made would otherwise stay in it with no open row behind it.
   `clip.sql` reads the latest table's columns from the catalog, so it does not need the pipeline's `column_types`.
   If the latest table does not exist, this step is skipped; the next ingest makes and fills it.
6. **Stamp `update_times`**: `archive_update_time`, and `latest_update_time` if step 5 ran.

The user triggers on the table and its partitions are disabled during the
clip, so the restore isn't itself audited. Disabling them also locks out
concurrent writers. The result matches what ingesting only the pre-cutoff files
would have produced, up to the lineage caveat in step 1. The same holds for
the latest table, which takes its lineage from the open rows.
`test_clip_restores_state_before_cutoff` in
`tests/common/test_versioning_scenarios.py` checks this for every versioning
scenario.

## When it refuses

Each guard raises and rolls the whole transaction back.

- **A run before the cutoff was ingested after a clipped run.** The restore
  assumes runs were applied in release-date order around the cutoff. Otherwise
  a late pre-cutoff run may have closed rows past the cutoff or rewritten rows
  the clipped runs created. This trips when older history was backfilled after
  live runs past the cutoff. For those tables, pick a later cutoff or rebuild
  the table with `drop_versioning_tables` and a full backfill.
- **Rows after the cutoff belong to runs that are not clipped.** A pre-cutoff
  run wrote a version starting past the cutoff, so step 2 would delete real
  data. Look before forcing anything.
- **A row to reopen has no finished run at or before its version start.**
  Every version start is some run's release date, so this only happens if
  `pipeline_runs` rows were deleted by hand.

## Cutoff and replay windows

The clip filters on `report_ts_nominal`, but backfill DAGs choose files by
the S3 `source_date`. They only line up when the pipeline sets
`report_ts_nominal` from the file date (claims does). Check that for a
pipeline before relying on `start_date = cutoff`. Otherwise the replay can
skip or double-ingest files at the boundary.

## Runtime

Step 1 reads the rows to reopen through the `report_ts_nominal_end` index and
looks their runs up in `pipeline_runs`. Step 3 finds the clipped runs' audit
rows through the `<table>_audit(pipeline_run_id)` index; they sit at the end
of the heap because the audit table is append-only. The `VACUUM` in
the last task then truncates the emptied tail, so later inserts keep the heap
in `pipeline_run_id` order. Live ingests for the table must stay paused for
the whole run.
