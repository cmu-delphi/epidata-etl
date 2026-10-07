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
   clips in one transaction, then runs `VACUUM (ANALYZE)` on the table and its
   audit table and rebuilds the metadata tables.
4. Repeat for each versioned table of the pipeline (claims has two).
5. Unpause the pipeline, then rerun the backfill with `start_date` set to the
   cutoff.
6. If the pipeline has nowcasts, rerun `<pipeline>_nowcast_backfill` for the
   clipped dates. Backfills don't trigger nowcasts.

## What it does

For a cutoff `c`, the clipped runs are this table's `pipeline_runs` with
`report_ts_nominal >= c`. Then:

1. **Reopen rows the clipped runs closed** (`start < c <= end`). Each one is
   restored from its latest audit entry written by an earlier run, which brings
   back its `report_ts_nominal_end`, `pipeline_run_id` and `report_ts_actual`.
   `comments` is left alone because the audit triggers don't record it. It is
   empty except when debug comments are on.
2. **Delete rows the clipped runs created** (`start >= c`).
3. **Delete the audit rows the clipped runs wrote.**
4. **Delete the clipped `pipeline_runs`.**

The user triggers on the table and its partitions are disabled during the
clip, so the restore isn't itself audited. Disabling them also locks out
concurrent writers. The result matches what ingesting only the pre-cutoff files
would have produced. `test_clip_restores_state_before_cutoff` in
`tests/common/test_versioning_scenarios.py` checks this for every versioning
scenario.

## When it refuses

Each guard raises and rolls the whole transaction back.

- **A run before the cutoff was ingested after a clipped run.** The audit
  restore assumes runs were applied in release-date order around the cutoff.
  This trips when older history was backfilled after live runs past the
  cutoff. For those tables, pick a later cutoff or rebuild the table with
  `drop_versioning_tables` and a full backfill.
- **A row to reopen has no earlier audit entry.** This usually means
  something rewrote key columns in the versioned table without also rewriting
  the audit table, for example a migration that relabels `fill_method` with
  triggers disabled. The audit join then misses. Run the clip *before* such a
  relabel, or make the relabel also update the audit table.
- **An earlier audit entry already ends after the cutoff**, or **rows after
  the cutoff belong to runs that are not clipped.** The table is inconsistent
  in a way the clip can't reason about, so look before forcing anything.

## Cutoff and replay windows

The clip filters on `report_ts_nominal`, but backfill DAGs choose files by
the S3 `source_date`. They only line up when the pipeline sets
`report_ts_nominal` from the file date (claims does). Check that for a
pipeline before relying on `start_date = cutoff`. Otherwise the replay can
skip or double-ingest files at the boundary.

## Runtime

Step 1 scans the audit table once for the rows being reopened. On dev claims
`outpatient_ov` (about 4B audit rows) this takes over an hour. Live ingests for
that table must stay paused for the whole run.
