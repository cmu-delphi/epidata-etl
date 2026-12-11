# Tools

## What these tools are

`etl` and the scripts in `tools/` are operator tools: a person runs them by hand, on their
own machine, against Delphi's own buckets and databases. Their inputs (S3 keys, manifests,
SQL, filenames) come from our own pipelines and from the operator, not from untrusted users.
Anything that deletes or overwrites (`--delete`, `apply-manifest`, `pg kill`, `pg dequeue`,
archive dedup) is dry-run by default, and `upload` backs up the remote prefix first.

So the bar is "is data lost by a documented command used as documented". Hostile or
malformed inputs (path traversal in keys, SQL injection, quoting tricks in ad-hoc SQL) are out
of scope and not worth hardening; when one comes up in review, note it and move on.

## Prerequisites

Install `uv` and `just`, then run `just doctor`: it checks the remaining tools (direnv, AWS
CLI v2, Docker, Astronomer CLI), prints an install hint per missing one for macOS or Linux,
and reports which credentials are loaded without printing their values. The full table is
in the root [README](../README.md#setup). Nothing here needs a container: `etl.py` declares
its Python dependencies inline, so `uv` installs them on first run.

## Regression Harness

`etl regression` (code in `tools/etlkit/regression.py`) is a fully-automated pipeline
integration testing tool.

> **Run `etl regression` from the repo root.** It finds `tests/data/full/` relative to the
> working directory (so `just regression-test` can run a pinned copy from a temp dir),
> and exits with an error anywhere else.

### Quickstart

Intended workflow:

```sh
# Switch to the trunk branch.
git checkout dev

# Trigger all active DAGs (specified in PIPELINES) in backfill and regular asset mode. Runs geomap first.
uv run tools/etl.py regression run

# Once all DAGs are done running without a problem, copy all active DAG versioning tables to the 'snapshot' schema.
uv run tools/etl.py regression snapshot

# Switch to your feature branch.
git checkout feature

# Clear out old run data and run the pipeline again.
uv run tools/etl.py regression clean-run

# Compares all active DAG versioning tables to the tables in the 'snapshot' schema.
# Will report if there are any differences in the versioning tables.
uv run tools/etl.py regression compare
```

`run` and `clean-run` report every failed DAG run (with per-task log tails) and
exit nonzero, so it's safe to chain the commands above under `set -e` — a broken
run aborts before snapshotting or comparing garbage. `just regression-test <revision>` automates the whole sequence, including the checkouts
and an optional respawn. It pins a copy of `tools/etl.py` and `tools/etlkit/` first,
so both passes run the same harness.

### Setup

Setup requires specific files loaded in Minio for every DAG.
This ensures that the snapshot doesn't drift and the comparison stays valid.
You can download the needed files [here](https://drive.google.com/drive/folders/135NZdUAXGNChy98zFgVSdzVZPkUJw4Y7?usp=drive_link).
Untar with `mkdir -p tests/data/full/ && tar xzf epidata-mini-s3.tar.gz -C tests/data/full/`. 
Upload to your local Minio with `aws s3 cp tests/data/full/ s3://localdev --recursive` (or `just load-minio-test-data`).
Check that the file structure is appropriate with `aws s3 ls s3://localdev --recursive`.
You should now be set to use this script.
(Note that the claims files are not included, since they are private and sensitive. 
For the claims pipeline to work, update your connections with the right FTP credentials.)

### Updating the files

Whether we add a new DAG or just want to add some new files for testing, use this to bundle up the files
and upload them to Google Drive.

```sh
# Pack up, preserving relative paths (exclude the versioning scenarios).
tar czf epidata-mini-s3.tar.gz -C tests/data/full --exclude=./versioning .

# Peek into the archive, to inspect paths.
tar tzf epidata-mini-s3.tar.gz | less

# Unpack.
mkdir -p tests/data/full/ && tar xzf epidata-mini-s3.tar.gz -C tests/data/full/
```

### Coverage

Each pipeline fires about one asset event, so a full pass takes roughly 10 minutes. The source of truth is
`PIPELINES` and `VERSIONED_TABLES` in `tools/etlkit/regression.py`; only `*_versioned.*` Postgres tables are diffed.

| Pipeline | What runs | Notes |
|---|---|---|
| nhsn, nssp, pophive | one narrowed backfill window (1 event) | Fixtures in MinIO. |
| nwss | one backfill date, all 6 datasets (6 events) | `nwss_wval` and other consumers read tables built from every dataset. |
| nrevss, flusurv, sleepcycle, quartz | one `*_asset_ingestion` run (quartz: covid only) | flusurv fetches live GRASP data on its first run; it is then cached in MinIO, so later passes reuse it as long as MinIO is not wiped. |
| claims_data | `claims_data_inpatient_adm_asset` with `lookback_days: 1` | Needs real credentials in `ftp_delphi_default`; skipped with a message otherwise. The DAG default of 7 days gives about 10 events. |
| nickel | `nickel_asset_ingestion` with `source_date: 2026-11-27` | Needs the `nickel_default` SFTP connection. A manual run defaults to today's date, which is not on the server. |
| rvdss | excluded | Falls back to a live dashboard fetch; the current upstream file has `pos_hpiv_untyp` instead of `pos_hpiv_other`, so `normalize_rvdss_table` fails. Add a pinned fixture to re-enable. |
| nwss_wval | excluded | Falls back to a live Socrata fetch whose sites the frozen nwss fixture does not know, so `validate_sewershed_coverage` fails. `Pipeline(late=True)` already fires it after everything else (it reads the crosswalk `nwss` builds). |
| fluview, nndss, vha_respiratory | no runs defined | |
| delphi_stlt_dashboards | not covered | It writes parquet and a DuckLake, not versioned tables. |

Operating notes:

- A run aborts if no task finishes and no run changes state for 15 minutes (`STALL_TIMEOUT_MIN`), and prints which tasks hold the worker slots. Each in-flight pipeline run holds a poke-mode `wait_for_queue_ordering` slot, so `max_concurrent_pipeline_runs` is 2; with 10, enough queued runs filled Airflow's 32 slots and nothing could progress.
- Wait for `just load-minio-test-data` to finish before the first run, and run `just load-airflow-connections` after a fresh `astro dev start` (claims and nickel need the credentials in it).
- The geomap DAG expects `geomap/sources/vha/fips_vha_facility.csv` and `.../vha/VAEnrolleesByCounty.xlsx` in MinIO; the fixture bundle ships them under `va/`, so copy them across until the bundle is fixed.
- Moving the stack to a new Postgres major version needs the metadata volume (`<project>_postgres_data`) removed. The data Postgres is a bind mount, so the snapshot schema survives.

### Adding a DAG to the harness

Three touch points in `tools/etlkit/regression.py` (sleepcycle is a minimal example of all
three):

1. A `Pipeline(...)` entry in `PIPELINES` with the DagRun(s) that fire it (usually
   just the `<dag>_asset_ingestion` DAG with `COMMON_PARAMS`).
2. A `VersionedTable("<dag>_versioned.main", extra_keys=[...])` entry in
   `VERSIONED_TABLES`, so `snapshot`/`compare` cover the new versioning table.
3. Fixture files for the DAG in MinIO (see §Setup) — and add them to the Google
   Drive bundle per §Updating the files, so the shared snapshot stays valid.

## ETL CLI

`tools/etl.py` is a Typer CLI for operating the pipelines: Postgres, S3 and SFTP
commands, grouped as `etl pg`, `etl s3` and `etl sftp`,
plus `etl airflow` (§Airflow Trigger) and `etl regression` (§Regression
Harness). The command code lives in `tools/etlkit/`, one module per group. Run it
with `uv run tools/etl.py ...` or `just etl ...`; `--help` works at every level.

**Profiles.** `--profile {local, dev, prod, experimental}` (default `local`) selects both the
Postgres credentials and the S3 side. PG creds come from env vars with the
matching prefix — `{LOCAL,DEV,PROD,EXPERIMENTAL}_HOST`, `_USER`, `_PASSWORD` required,
`_PORT`/`_DATABASE` optional (defaults 5432/`postgres`) — loaded via direnv.
When the `LOCAL_*` vars are unset, `local` falls back to the compose stack's data
Postgres (`127.0.0.1:5433`, `postgres`/`postgres`).
S3: `local` targets MinIO (`localdev` bucket); `dev`/`prod` use the named
`~/.aws/credentials` profiles (`delphi-etl-development`/`-production`) against
`delphi-source-stash-test` / `delphi-data-ops-s3-production`, clearing any
MinIO-pointing `AWS_*` env vars first (see `PROFILE_AWS` in `etlkit/profiles.py`).
`experimental` is the `epidata-etl-experimental` Astro deployment.
Its bucket is `delphi-forecasting-s3-development`, read with the `delphi-etl-experimental` AWS profile.
To give experimental a disposable copy of one pipeline's raw prod data, sync the prefix across, then let its DAGs rebuild the tables:

```sh
uv run tools/etl.py s3 sync prod:nhsn/ experimental:nhsn/              # dry run
uv run tools/etl.py s3 sync prod:nhsn/ experimental:nhsn/ --no-dry-run
```

**NEVER touch the dev, prod, or experimental profiles without being explicitly asked to do so.**

```sh
# Run ad-hoc SQL on the target Postgres (rolls back unless --write; '-' reads stdin).
uv run tools/etl.py pg sql 'SELECT COUNT(*) FROM nssp_versioned.main' --profile dev

# The script is sent as written. VACUUM and CREATE INDEX CONCURRENTLY can't share a call with
# other statements, so run each on its own.
uv run tools/etl.py pg sql 'VACUUM (ANALYZE) nssp_versioned.main' --profile dev --write

# Estimated rows, sizes, indexes and last vacuum/analyze for a table (catalog stats only, no scan).
uv run tools/etl.py pg info nssp_versioned.main --profile local

# List non-idle queries on the target Postgres (wait events, duration, truncated SQL).
uv run tools/etl.py pg ps --profile local

# Dry-run / kill active queries on the target Postgres (dry run default, --no-dry-run to terminate).
uv run tools/etl.py pg kill --profile dev --pid 5232
uv run tools/etl.py pg kill --profile prod --like '%claims_data%' --no-dry-run

# Dry-run delete run_queue entries before a given YYYYMMDDTHHMM (add --no-dry-run to actually delete).
uv run tools/etl.py pg dequeue 20260101T0000 --profile local

# Replace a slice of a table on one profile with the same slice from another (never --to prod).
# Binary COPY in one transaction with the table's user triggers off; it commits only if the row
# count and a row hash agree on both sides. Dry run (row counts only) by default.
uv run tools/etl.py pg copy claims_data_versioned.inpatient_adm --from prod --to experimental \
    --where "geo_type IN ('nation','state') AND report_ts_nominal_start < '2021-02-01'"
uv run tools/etl.py pg copy claims_data_versioned.inpatient_adm --from prod --to experimental \
    --where "geo_type IN ('nation','state') AND report_ts_nominal_start < '2021-02-01'" --no-dry-run

# Dump any single table to parquet.
uv run tools/etl.py pg dump-table sleepcycle.sleepcycle_long_20260624t232915 --profile local

# List keys in the profile's bucket under a prefix, or matching a glob (-l adds time and size).
uv run tools/etl.py s3 ls --profile prod
uv run tools/etl.py s3 ls nssp/20250613/ -l --profile dev
uv run tools/etl.py s3 ls 'nssp/*/*' --profile local

# Read a CSV / CSV.gz / Parquet from the profile's S3 bucket via polars (extension dispatched).
uv run tools/etl.py s3 cat quartz-stash/flu/2026_04_16_16_19/fakequartzdata.csv --profile local
uv run tools/etl.py s3 cat nssp/20260318/pull_data.csv.gz --profile prod
uv run tools/etl.py s3 cat geomap/geomapper_crosswalk.parquet --schema --profile dev

# Single-key S3 transfer to/from the profile's bucket.
uv run tools/etl.py s3 get nssp/20260318/pull_data.csv.gz /tmp/pull.csv.gz --profile dev
uv run tools/etl.py s3 put /tmp/pull.csv.gz nssp/20260318/pull_data.csv.gz --profile dev

# rsync-style sync between local dirs and '<profile>:<prefix>' S3 locations (dry run by default).
# An unknown '<name>:' prefix is an error; write './<name>:...' for a local path with a colon.
uv run tools/etl.py s3 sync tests/data/full/geomap local:geomap/
uv run tools/etl.py s3 sync dev:nssp/ /tmp/nssp-mirror --delete

# Per-source table of dev vs prod raw keys (also `just s3-drift`).
uv run tools/etl.py s3 drift

# Claims SFTP helpers (use CLAIMS_* env vars, not the profile system; CLAIMS_DIR is the vendor directory).
uv run tools/etl.py sftp ls --n 20
uv run tools/etl.py sftp ls --date 2026-03-15
uv run tools/etl.py sftp get <filename>
```

The geomap crosswalk recipes are documented under §Geo Crosswalk below. `raw_fixes/archive_dedup.py`
holds the raw-archive dedup primitives used by one-off scripts; see
[raw_fixes/AGENTS.md](raw_fixes/AGENTS.md).

## Airflow Trigger

`etl airflow trigger <dag_id>` triggers a DAG over the Airflow REST API and can block
on the result. The deploy workflows run it after each deploy to reload the geo
crosswalk tables (`etl airflow trigger geomap --quiet-window --wait`). It targets
`DEPLOYMENT_URL` / `ASTRO_API_TOKEN` when set, otherwise local Airflow on `:8080`.
The REST client is `AirflowClient` in `tools/etlkit/airflow.py`, and
`tests/tools/test_airflow_client_integration.py` pins the Airflow responses it
relies on (it runs against local Airflow and skips when that isn't up).

```sh
# Wait for the new code to be parsed, wait for pipelines to go idle, trigger, and block on the run.
uv run tools/etl.py airflow trigger geomap --quiet-window --wait
```

## Geo Crosswalk

Crosswalk parquets are **built by the geomap manager DAG**. The build logic
lives in
`dags/common/pipeline/utils/crosswalk_build.py`:

- The legacy 2019/2020 crosswalks are assembled from online-only data; the DAG
  builds `geomapper_crosswalk_2019/20200101.parquet` to S3 on demand if absent.
- Newer crosswalks are built from a raw GeoCorr export. Drop a file named
  `geocorr_YYYYMMDD.csv` (or `geocorr_YYYYMMDD.csv.gz`) under the `geomap/`
  prefix in the bucket and the DAG converts it to
  `geomapper_crosswalk_YYYYMMDD.parquet`. The export comes from
  [this Google Drive folder](https://drive.google.com/drive/u/1/folders/10YYBqjKNc9P2KPfxydFVD5uDWpc2pCN9);
  see the build module docstring for the GeoCorr variable selection. No manual
  `iconv` cleanup of non-UTF8 county names is needed — the build reads lossily.

The build also reads `geomap/census_regions_divisions.csv` and `geomap/state_regions.csv` (county FIPS to California RPHO region, the only `state_region` source so far) from the bucket and
fetches a few public GitHub/SEER tables over the network, caching a verbatim
copy of each under `geomap/sources/` on first fetch (set the DAG's
`refresh_source_cache` param to re-fetch when upstream changes).

To sync the crosswalk inputs between the local dir and the buckets, use the
`crosswalk-push` and `crosswalk-pull` Justfile recipes (built on `etl s3 sync`). Both
are dry runs unless you pass `--no-dry-run`:

```sh
# push: upload the inputs in tests/data/full/geomap to the dev and prod buckets
just crosswalk-push
just crosswalk-push --no-dry-run

# pull: mirror the dev bucket's full geomap/ prefix into tests/data/full/geomap
just crosswalk-pull --no-dry-run
```

Push uploads only the inputs (never the parquet outputs the DAG writes) and, on a
real run, backs up each bucket's `geomap/` prefix to `tools/geomap_backups/<profile>_<ts>/`
first. Pull mirrors the *entire* prefix (inputs, parquets, `sources/`) into the local
dir. To push to the local MinIO, call `etl s3 sync` directly with `local:geomap/`.

## Visualize Versioning Test Scenarios

The versioning test scenarios are defined in `tests/common/versioning_scenarios.py`.
`tests/common/test_versioning_scenarios.py` writes them to `tests/data/full/versioning/` on
every run, and this tool plots them (it asks you to run the test first if they're missing):

- X-axis: Source timestamp (when data claims to be from)
- Y-axis: Pipeline timestamp (when we learned about it)
- Scatter points: Individual insertions (forward data on diagonal, patches above)
- Horizontal bars: Version ranges resulting from insertions
- Subplots per key, with hover info showing details

```sh
uv run pytest tests/common/test_versioning_scenarios.py
# Plot one scenario, or all of them with no argument.
uv run tools/visualize_versioning_tests.py split_right
open tests/data/full/versioning/split_right/visualization_split_right.html
# A failing scenario writes actual_result.csv next to its inputs; plot that instead of the expected timeline.
uv run tools/visualize_versioning_tests.py split_right --snapshot-file tests/data/full/versioning/split_right/actual_result.csv
```
