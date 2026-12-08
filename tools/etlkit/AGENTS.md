# etlkit

Command modules of the ops CLI `tools/etl.py` (Typer).
Each module defines one `app` that `etl.py` mounts as a command group; usage is in `tools/README.md` §ETL CLI.

- `profiles.py`: `--profile local|dev|prod|experimental` maps to Postgres creds (`<PREFIX>_HOST`, ... env vars) and an S3 bucket. `get_conn()` and `aws_session()` are the only ways other modules reach a server.
- `pg.py`: `etl pg` commands (sql, ps, kill, dequeue, dump-table, info, copy).
- `pg_copy.py`: logic of `etl pg copy`. It replaces a WHERE slice of one table on the target with the source slice, by binary COPY with user triggers off, and commits only when the row count and row hash agree. It refuses a target whose user triggers are not all in the ordinary enabled mode, moves target sequences past the copied IDs, and gives the source connection its settings back. Tested in `tests/tools/test_pg_copy.py` against the local data Postgres.
- `s3.py`, `s3_sync.py`: `etl s3` commands and the rsync-style sync planner.
- `sftp.py`, `airflow.py`, `docker.py`: `etl sftp`, `etl airflow`, and container helpers.
- `regression.py`: the local regression harness (`etl regression`).
- `output.py`: shared result printing.

Write commands are dry runs by default (`--no-dry-run` to act) or read-only unless `--write`.
Never write to prod: `pg copy` refuses `--to prod`.
