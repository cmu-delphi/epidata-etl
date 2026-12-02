# tools/ TODO

Open work on `tools/etl.py` and `tools/etlkit/`. See `tools/README.md` for what exists today.

## Verify in CI

- [ ] Watch the first `deploy-development` run that uses `etl airflow trigger geomap --quiet-window --wait`.
  It installs `etl.py`'s inline deps and no longer sets `AIRFLOW_HOME`.
- [ ] Same for the next `deploy-production` and `deploy-experimental` runs.

## Infra and sync

- [ ] Check S3 bucket versioning on dev and prod (`aws s3api get-bucket-versioning --bucket <name> --profile <p>`).
  Enable it with a lifecycle rule expiring noncurrent versions after 30-90 days. A wrong `--delete` or
  overwrite is then recoverable, and the backup-before-upload step in `upload_archive` becomes redundant.
- [ ] Consider replacing `sync_up`, `sync_down` and `sync_across` in `etlkit/s3_sync.py` with a thin wrapper
  that builds an `rclone sync` command from a profile. rclone handles multipart ETags, MinIO, `--dry-run`
  and `--backup-dir`; the only thing it won't do is compare `.gz` files by decompressed content.
- [ ] Make locally written `.gz` files deterministic (`gzip.GzipFile(..., mtime=0)` / `gzip -n`) so identical
  content gives identical bytes, then do a one-time rewrite of all raw files with mtime 0. After that the
  gz-content comparison in `_differs` can go.

## Later

- Move `apply-manifest` (`etlkit/s3.py`) and `etlkit/archive.py` next to `tools/raw_fixes/`: only the one-off
  raw-fix scripts use them. Drop `s3_sync.sync_across` if the dev/prod bucket-to-bucket recipes go unused.
- Remote Airflow ops against the Astronomer deployments: list running runs, fetch logs for a run,
  batch-cancel runs. `AirflowClient` plus profiles is the base. `etl regression kill` could become
  `etl airflow cancel --profile local`.
- An Astro run log searcher and analyzer: step timings, table stats, task durations.
- A lighter CI install for `etl airflow trigger`, if install time becomes a problem.
- `tools/raw_fixes/2026-10-08_claims_fill_method.py`: only its `FM_*` constants are claims-specific. The ctid-batched
  walk, index drop/rebuild, trial batches and `--start-block` resume could become a generic
  `etl pg batch-update` the next time a large-table backfill comes up.

## Command map

Old commands from `etl_utils.py`, `deploy_development.py` and `trigger_local.py`, and their replacements.

| Old | New |
|---|---|
| `etl_utils execute-on-postgres` | `etl pg sql` |
| `etl_utils read-postgres-queries` | `etl pg ps` |
| `etl_utils kill-postgres-queries` | `etl pg kill` |
| `etl_utils dequeue` | `etl pg dequeue` |
| `etl_utils dump-table` | `etl pg dump-table` |
| `etl_utils info` / `list-indexes` / `size-breakdown` | `etl pg info <schema.table>` (new, generic, read-only) |
| `etl_utils read-s3-file` | `etl s3 cat` |
| `etl_utils s3-download` / `s3-upload` | `etl s3 get` / `etl s3 put` |
| `etl_utils list-delphi-buckets` + `s3-list-keys` | `etl s3 ls` (prefix or glob) |
| `etl_utils s3-sync` | `etl s3 sync` |
| `etl_utils s3-drift` | `etl s3 drift` |
| `etl_utils crosswalk-sync` | `just crosswalk-push` / `just crosswalk-pull` (built on `etl s3 sync`) |
| `etl_utils sftp-list` + `sftp-list-date` | `etl sftp ls [--date D] [--n N]` |
| `etl_utils sftp-download` | `etl sftp get` |
| `etl_utils dedup-archive` / `merge-archives` | `tools/raw_fixes/2026-06-18_archive_dedup_merge.py` (historical); dedup primitives in `raw_fixes/archive_dedup.py` |
| `etl_utils migrate-claims-fill-method` | `tools/raw_fixes/2026-10-08_claims_fill_method.py` (historical) |
| `deploy_development.py trigger-and-wait` | `etl airflow trigger` |
| `trigger_local.py run/clean-run/snapshot/compare/kill/clear/drop` | `etl regression run/clean-run/snapshot/compare/kill/clear/drop` |

Removed with no direct replacement: `dump`, `load`, `copy-db`, `migrate-enum`, `cast-long-table`,
`migrate-covering-index`, the `bench-*` and `explain-read-*` benchmarks, `vacuum` (use `etl pg sql`),
`grant-permissions` and `nuke-snapshots` (utility DAG), `nuke-runs` (`etl regression kill`),
`parquet-sort-bench`, `count-lines`, `check-buildnumber`, `astro-task-timings`, `extract-timings`,
`extract-table-stats`, `check-time-windows`.
