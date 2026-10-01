# versioning SQL

Jinja SQL templates for versioned tables, rendered by `dags/common/pipeline/task_groups/`.

Per versioned table `{dag}_versioned.{vt}` there is an audit table, a latest table `latest_{vt}` (one row per key, equal to the open rows), and metadata tables `metadata_{vt}_*`.
The shared `versioning` schema holds `pipeline_runs`, `run_queue`, and `update_times` (commit time of the last archive, latest, and metadata write).

- DDL: `initialize.sql` (versioned + audit tables), `initialize-latest.sql` (latest table + update_times), `triggers.sql` (audit triggers).
- Ingest, in order: `ingest-setup.sql` (register run) → `latest.sql` (upsert, in-order runs only, own commit) → `ingest-previous-version.sql` → `ingest-enrich.sql` (builds `_enriched`) → `ingest-update.sql` → `ingest-insert.sql` → `latest.sql` patch mode (out-of-order runs only) → `metadata.sql`.
- `update-time.sql` records a write in `update_times`; run it in the same transaction as the write.
- `latest.sql` and `metadata.sql` have rebuild modes for repair after pipeline_runs rollbacks.
