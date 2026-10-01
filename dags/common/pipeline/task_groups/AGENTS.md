# task_groups

Reusable Airflow task groups shared by pipeline DAGs.

- `versioning.py`: `make_versioning_tasks` task group (queue wait, table setup, ingest, index rebuild, dequeue), plus index and grant helpers shared with `dags/delphi_utility_dags.py`.
- `versioning_ingest.py`: `run_versioning_ingest`, the body of the ingest task. It commits three transactions in order: register the run, upsert the latest table, then load the versioned and metadata tables. `value_changed_sql` is the change test shared by the latest upsert and ingest-enrich.

All SQL templates live in `include/sql/common/versioning/` (see the AGENTS.md there).
