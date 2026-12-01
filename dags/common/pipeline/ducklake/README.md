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

## Not done yet

Compaction and snapshot expiry, a loader for a whole canonical output directory, and wiring
into the DAG. See `docs/STLT_DASHBOARDS_MIGRATION.md`.
