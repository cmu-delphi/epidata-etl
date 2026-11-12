# Migrations

One-off SQL applied by hand at merge time, numbered in order. Each file starts
with a header that says what it changes, why, and whether it is safe to re-run.

## Metadata tables must be rebuilt after editing versioned rows

Every `<schema>_versioned.<table>` has four companion tables,
`metadata_<table>_{time_value,all_versions,other_keys,coverage_crossref}`,
maintained incrementally by `include/sql/common/versioning/metadata.sql` on
each ingest. The incremental update only ever adds, because a normal ingest
only inserts rows or closes them. It cannot see a migration that:

- rewrites a key column (`signal`, `geo_type`, `geo_value`, `fill_method`,
  `time_value`, ...) — e.g. 0001, 0011, 0012,
- deletes or de-duplicates versioned rows, or rolls back `pipeline_runs`,
- changes `report_ts_nominal_start`.

Any migration that does one of these leaves stale entries in the metadata
tables and the API keeps serving them. The migration must end with a rebuild
of the metadata tables of every table it touched. Either:

- run the `refresh_metadata_tables` utility DAG (`dags/delphi_utility_dags.py`)
  with the table's `dag_schema`, `version_table_name`, `primary_keys` and
  `metadata_keys`, or
- render `metadata.sql` with `metadata_rebuild: true` and the same params, and
  append it to the migration.

Say which one in the migration header. Migrations that only touch indexes,
audit tables or value columns do not need this.

## Rolling data back for a replay

To undo the runs since some date so a backfill can replay them on new code, use
the `clip_versioned_table` utility DAG ([docs/CLIP_VERSIONS.md](../../../docs/CLIP_VERSIONS.md))
instead of a one-off migration.

## Applied

Migrations are applied by hand, so this table is the only record of where they
have run. Add a row when a migration merges and fill in the date when it is
applied on each environment. Applied migrations are done: their metadata
rebuilds are done too, and they need no further changes.

| Migration | Dev | Prod |
|---|---|---|
| 0001–0011 | applied (dates not recorded) | applied (dates not recorded) |
| 0012_claims_fill_method_source | applied ~2026-10-08 | applied 2026-10-08 |
| 0013 (nickel schema rename) | applied before 2026-10-29 | applied 2026-10-30 |
| 0014 (quartz schema rename) | applied before 2026-10-29 | applied 2026-10-30 |
| 0015_nrevss_time_value_date | applied (date not recorded) | applied 2026-10-30 |
| 0016_nowcast_registry_finished_at | not applied | not applied |
| 0017_nowcast_canonical_artifact_ids | not applied | not applied |
| 0018_nowcast_registry_key_train_data_end | not applied | not applied |
| 0019_nowcast_copy_fits_to_exclusion_artifacts | not applied | not applied |

0013 and 0014 were removed once every environment had run them; the
private archive keeps them at tag v1.4.15.
