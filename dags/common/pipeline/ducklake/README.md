# DuckLake utilities

Shared helpers for pipelines that store their data in a DuckLake: Parquet files in
S3, with the table catalog in the same Postgres the other pipelines use (its own
schema, `ducklake`). Used first by `delphi_stlt_dashboards`.

## Pieces

- `connection.py`: `limited_connection` (a memory-bounded DuckDB, same settings idea as
  `PostgresHookDelphi.write_parquet_file_to_postgres`), `LakeConfig`, `connect_lake`,
  `ensure_catalog_schema`, `lake_config_from_airflow`.
- `tables.py`: the `stlt_dash.snapshot` and `stlt_dash.archive` tables, both partitioned by
  `(state, source)`, and `ensure_tables`.
- `ingest.py`: `ingest_run` and the functions it is built from.

## Data model

Rows use the canonical long schema. A run produces one full snapshot with a single
`report_time`; the snapshot table keeps each one as written.

The archive is derived from the snapshots and holds only changes: a row at version R means
that series' value was new, different from the previous snapshot, or gone (`is_deleted`).
"As of D" is the latest row per series with `report_time <= D`, deletions dropped
(`archive_as_of_sql`). Because `snapshot` is the source of truth, the archive can be rebuilt
at any time with `replay_archive`.

## Architecture record: two tables, not one per version

We considered one table per report time (what the earlier manual experiments did). We use two
logical tables instead and let DuckLake's metadata do the splitting:

| Table | Holds | Role |
|---|---|---|
| `stlt_dash.snapshot` | every full snapshot, keyed by `(state, source, report_time)` | source of truth; "what did the source say at R" is a filter, not a table |
| `stlt_dash.archive` | only the rows that changed (or vanished) at each `report_time` | derived; the diffed epi_archive layout; "as of D" queries |

Both tables are partitioned by `(state, source)`. `report_time` is deliberately not a partition
key. Each write is one file with one `report_time`, so DuckLake's per-file min/max statistics
already prune other versions, and partitioning on it would only make many tiny files. The
column is `measure` here; it becomes `signal` when we move to the V5 versioned table schema.

## Physical layout (what DuckLake does by default)

Measured with the real `ingest_run` on synthetic data (2 states x 2 sources x 5 weekly
versions, 200k rows each; file sizes are not representative because that data compresses
unrealistically well):

- Files: `<data_path>/stlt_dash/<table>/state=aa/source=s1/ducklake-<uuid>.parquet`. Only the
  partition columns become directories (Hive style).
- One ingest writes one new file per table per `(state, source)`. Nothing merges files
  automatically, so the file count grows by one per run until compaction exists.
- A query for one `(state, source, report_time)` shows all three filters pushed into the
  scan. The planner's row estimate for one version was ~138k of 1M rows in that partition.
- Rows within a file are in write order. A sorted layout (state, source, measure, geo,
  stratum, reference_time, report_time) is not implemented.
- `ALTER TABLE ... SET PARTITIONED BY` only affects files written afterwards; old files keep their
  layout and merge/rewrite won't move them, so re-laying-out history means re-ingesting into a new table.
- DuckLake has its own snapshot history (one per transaction). It is unrelated to our
  report-time versions.

## Rules that are easy to break

- Comparisons are null-safe: `stratum` is a nullable key column, `value` is nullable, and NaN
  must equal NaN. Use `IS [NOT] DISTINCT FROM`, never `=` or `!=`.
- A series that disappears gets a tombstone. Without it, as-of queries keep showing the dead
  series forever.
- `write_snapshot` refuses an empty file, so a failed scrape cannot tombstone everything.
- `ingest_run` verifies, for every version it touches, that the archive read back as of that
  version equals the stored snapshot, and rolls the transaction back if not.
- Patching history means replacing the snapshot and replaying forward from it. Never edit
  archive rows by hand.
- Data inlining is off (`DATA_INLINING_ROW_LIMIT = 0` in `connection.py`, applied by `connect_lake`
  everywhere, including tests). Small writes become Parquet files in S3, so there are at least two
  new files per pipeline per run and compaction is required. If catalog size or write latency
  becomes a problem, raising the limit is the first knob; inlined rows stay readable through any
  DuckLake attach. cast-api must attach with the same value.
- DuckLake time travel (`lake.snapshots()`) is not report-time versioning. Do not let snapshot
  expiry or file cleanup touch it casually.
- DuckDB `memory_limit` is a soft cap; keep it low, workers share memory.
- Pin DuckDB and the DuckLake extension identically here and in cast-api.

## Open questions and not done yet

- Tombstones. Today a series missing from a snapshot gets a tombstone, and reappearing later
  writes a new row. Upstream sources sometimes forget to report data for a week, so this may need
  to be optional, or we may simply report exactly what the source gave (tombstone, then
  resurrect), which ends up correct. Review before relying on it.
- Verification cost: `verify_version` gets slower as the archive grows. Make it incremental or
  opt-in once materialization is trusted.
- Compaction and snapshot expiry (a DAG with an owner), and sorting rows within files.
- A command to rebuild the whole archive from snapshots (`replay_archive` from the earliest
  version does it, with no wrapper).
- A loader for a whole canonical output directory, and wiring into the DAG.
- Test on real-sized data (the NSSP mirror, ~180 snapshots).

Tracked in `docs/STLT_DASHBOARDS_MIGRATION.md`.
