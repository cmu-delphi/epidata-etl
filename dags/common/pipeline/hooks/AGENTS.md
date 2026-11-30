# hooks

`postgres_hook_delphi.py` — `PostgresHookDelphi`, the Airflow `PostgresHook` that the pipelines use for Postgres.

- Writes: `write_polars_df_to_postgres`, `write_csv_file_to_postgres`, `write_csv_text_to_postgres` and `write_s3_file_to_postgres` load data with `COPY`.
  `write_parquet_file_to_postgres` streams parquet through the DuckDB postgres extension with bounded memory.
- `run_template` renders Jinja SQL with Airflow context; `run_locked` runs DDL behind an advisory lock.
