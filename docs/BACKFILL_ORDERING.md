# Backfill ordering

Backfill asset DAGs emit one asset event per source file, and each event
triggers a pipeline run. Versioning needs those runs to land in ascending
`report_ts_nominal` order, and the last event of each group carries the
finalize flags (`apply_backfill_order_flags`). So order matters at two points,
and each has its own guard.

## 1. Emission order (mapped task instances)

`create_asset_events.expand(...)` creates one mapped task instance (TI) per
file. The integer `map_index` is the file's position in the expanded list. The
scheduler queues schedulable TIs ordered by
`(-priority_weight, logical_date, map_index)` (`scheduler_job_runner.py`,
Airflow 3.2). All TIs of one mapped task share a DAG run and a priority, so
`map_index` decides the order. With `max_active_tis_per_dag=1`, only one TI
runs at a time, so events are emitted in list order.

Each backfill DAG therefore needs two things:

- **The list builder returns files sorted ascending** by source date (or the
  pull timestamp in the filename). `apply_backfill_order_flags` also assumes
  this order when it puts the finalize flags on the last entry.
- **`create_asset_events` sets `max_active_tis_per_dag=1`.** Without it,
  several TIs run concurrently and their emits race.

`map_index_template` (usually the filename) is only the label shown in the UI.
It does not affect ordering.

This comes from scheduler code, not a documented Airflow contract. A failed TI
that retries also lets later TIs run ahead of it while it waits.

## 2. Pipeline-run order (`run_queue`)

Asset-triggered runs have `logical_date=NULL` in Airflow 3, so the scheduler
does not start them in FIFO order (apache/airflow#70880). The `run_queue` table
works around this when `queue_throttle_assets=True`, which is the backfill
default:

- **Producer** (`throttle_asset_event` → `enqueue_and_wait_for_capacity`,
  `dags/common/asset/utils/helper_functions.py`): before emitting, it waits
  until fewer than `max_concurrent_pipeline_runs` runs are queued for every
  source, then inserts a row keyed by the pull timestamp in the filename
  (`queue_ts_from_key`). `map_index=0` skips
  the wait.
- **Consumer** (`wait_for_queue_ordering`,
  `dags/common/pipeline/task_groups/versioning.py`): before versioning, each
  run waits until no earlier-pull-timestamp row for the same DAG and
  source is queued. `dequeue_run` deletes the row once versioning finishes.

`sources` in `throttle_asset_event` must match the pipeline's
`version_table_name` values, since the consumer looks rows up by that name.

## What this does and does not cover

The queue reorders runs that are already enqueued. If emission were ever out of
order (an unsorted list, a retry, or a missing `max_active_tis_per_dag=1`), the
queue would catch the inversion only if the earlier file enqueued before the
later run reached versioning. With `max_concurrent_pipeline_runs=1`, the earlier
file would wait for capacity until the later run finished versioning, so the
inversion would go through unnoticed. Queue rows older than
`STALE_QUEUE_ENTRY_HOURS` are ignored, so a crashed run does not block the
queue forever.

## Known limitations

- **Every file loads, in `(source_date, pull timestamp)` order.** This is the
  order the live pipeline ingested them, except for patches (below), so a
  backfill reproduces live state. It also keeps every run on the fast path:
  `ingest-setup.sql` sets `is_latest=1` whenever the incoming release date is
  at or after every prior run's, and same-day files tie. Same-day pulls share a
  `report_ts_nominal`, so a later pull overwrites the earlier one's rows in
  place (`update_exact_match`) and the audit table keeps the old values. Keys
  only the earlier pull touched stay as it left them. See docs/REPORT_TIME.md.
  `latest_file_per_date` loads only the latest pull per `source_date` (per
  data type where a DAG has several; see `select_backfill_files`) for fewer
  runs, at the cost of dropping same-day files the live run ingested (NHSN
  `prelim` next to `main`, NSSP `github` next to `socrata`).
- **Patches replay under their release date.** A file for day D pulled on D+3
  loads right after D's other files, before D+1, so it never zigzags the
  version chain. The as-of answers match what the live order produced, since
  the release date is the version key either way; only the row layout can
  differ (the live order can leave two adjacent intervals with equal values).
- **Queue order can differ from emission order.** The queue orders by pull
  timestamp, emission by `source_date`. They differ only when a patch is pulled
  after later dates, and then only with `max_concurrent_pipeline_runs > 1`.
- **A backfill of part of a table's keys must not run behind newer runs.**
  Some tables get disjoint key sets from different files (NWSS writes one file
  per disease into `nwss_versioned.main`). `ingest-setup.sql` bounds an
  out-of-order run by the next later run of the whole table (`next_pipeline`),
  because the versioned table only stores changes and cannot tell a later run
  that restated a key unchanged from a later run that did not have the key.
  So if disease X's file for release D loads after any other file with a later
  release, X's new rows are closed at that later release, and X has no rows
  until its next file. As-of queries in that gap return nothing for X.
  Backfill every file of such a table together (NWSS `dataset_id=all`), or
  only over a range that ends before the table's other newer runs.
  Adding a new data type to such a table and backfilling its history alone hits
  this case.
