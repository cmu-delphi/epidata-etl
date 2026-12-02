# Migrations

One-off SQL that changes existing databases, applied by hand with `psql`.

## Writing a migration

Name the file `YYYY-MM-DD_<slug>.sql`, with the date you create it.
The slug keeps names unique when two migrations share a date.
Filename order is not run order.
If a migration depends on another one, say so in its header.

Start the file with a header that says what it changes, why, and whether it is safe to re-run.
Wrap the changes in a transaction, and end it with a row in `public.schema_migrations` that has the file name without `.sql`:

```sql
BEGIN;

-- changes

INSERT INTO public.schema_migrations (name) VALUES ('2026-11-20_example_slug')
ON CONFLICT (name) DO NOTHING;

COMMIT;
```

`tests/common/test_migrations.py` fails if a migration does not record itself.
If a migration cannot run in a transaction (for example `CREATE INDEX CONCURRENTLY`), run it with `psql -v ON_ERROR_STOP=1 -f path/to/migration.sql` (plus your connection options) and put the `INSERT` last. Stopping on the first SQL error prevents failed migrations from being recorded as applied.

### Metadata tables must be rebuilt after editing versioned rows

Every `<schema>_versioned.<table>` has four companion tables,
`metadata_<table>_{time_value,all_versions,other_keys,coverage_crossref}`,
maintained incrementally by `include/sql/common/versioning/metadata.sql` on each ingest.
The incremental update only ever adds, because a normal ingest only inserts rows or closes them.
It cannot see a migration that:

- rewrites a key column (`signal`, `geo_type`, `geo_value`, `fill_method`, `time_value`, ...), e.g. `2026-06-15_nwss_normalize_source_casing`, `2026-10-05_nhsn_fill_method_zero`, `2026-09-21_claims_fill_method_source`,
- deletes or de-duplicates versioned rows, or rolls back `pipeline_runs`,
- changes `report_ts_nominal_start`.

Any migration that does one of these leaves stale entries in the metadata tables, and the API keeps serving them.
The migration must end with a rebuild of the metadata tables of every table it touched.
Either:

- run the `refresh_metadata_tables` utility DAG (`dags/delphi_utility_dags.py`) with the table's `dag_schema`, `version_table_name`, `primary_keys` and `metadata_keys`, or
- render `metadata.sql` with `metadata_rebuild: true` and the same params, and append it to the migration.

Say which one in the migration header.
Migrations that only touch indexes, audit tables or value columns do not need this.

### Rolling data back for a replay

To undo the runs since some date so a backfill can replay them on new code, use the `clip_versioned_table` utility DAG ([docs/CLIP_VERSIONS.md](../../../docs/CLIP_VERSIONS.md)) instead of a one-off migration.

## Checking what ran

Each database records the migrations applied to it:

```sql
SELECT name, applied_at FROM public.schema_migrations ORDER BY name;
```

To find migrations in this folder that a database has not run, compare the file names with that list.

## History

Migrations before 2026-11-13 were numbered `NNNN_<slug>.sql`, which collided across branches.
They were renamed to the date of their first commit.
`2026-11-13_schema_migrations` created the table and backfilled them with a NULL `applied_at`.
The dates that were recorded by hand:

| Migration | Dev | Prod |
|---|---|---|
| formerly 0001–0011 | not recorded | not recorded |
| `2026-09-21_claims_fill_method_source` (formerly 0012) | ~2026-10-08 | 2026-10-08 |
| 0013 (nickel schema rename) | before 2026-10-29 | 2026-10-30 |
| 0014 (quartz schema rename) | before 2026-10-29 | 2026-10-30 |
| `2026-10-28_nrevss_time_value_date` (formerly 0015) | not recorded | 2026-10-30 |

0013 and 0014 were removed once every environment had run them.
The private archive keeps them at tag v1.4.15 under their numbered names.
They are not in `public.schema_migrations`.
