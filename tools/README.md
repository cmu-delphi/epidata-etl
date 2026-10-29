# Tools

## Trigger Local

This is intended to be a fully-automated, luxury, pipeline integration testing tool. 

### Quickstart

Intended workflow:

```sh
# Switch to the development branch.
git checkout development

# Trigger all active DAGs (specified in the script) in backfill and regular asset mode. Runs geomap first.
uv run tools/trigger_local.py run

# Once all DAGs are done running without a problem, copy all active DAG versioning tables to the 'snapshot' schema.
uv run tools/trigger_local.py snapshot

# Switch to your feature branch.
git checkout feature

# Clear out old run data and run the pipeline again.
uv run tools/trigger_local.py clean-run

# Compares all active DAG versioning tables to the tables in the 'snapshot' schema.
# Will report if there are any differences in the versioning tables.
uv run tools/trigger_local.py compare
```

`run` and `clean-run` report every failed DAG run (with per-task log tails) and
exit nonzero, so it's safe to chain the commands above under `set -e` — a broken
run aborts before snapshotting or comparing garbage. `just regression-test <base>
<revision>` automates the whole sequence, including the branch checkouts and an
optional respawn.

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

### Adding a DAG to the harness

Three touch points in `trigger_local.py` (sleepcycle is a minimal example of all
three):

1. A `Pipeline(...)` entry in `PIPELINES` with the DagRun(s) that fire it (usually
   just the `<dag>_asset_ingestion` DAG with `COMMON_PARAMS`).
2. A `VersionedTable("<dag>_versioned.main", extra_keys=[...])` entry in
   `VERSIONED_TABLES`, so `snapshot`/`compare` cover the new versioning table.
3. Fixture files for the DAG in MinIO (see §Setup) — and add them to the Google
   Drive bundle per §Updating the files, so the shared snapshot stays valid.

## ETL Utils

`tools/etl_utils.py` is a grab-bag Typer CLI for benchmarking and operating the
SCD2 versioning pipeline (writes + reads) against local or remote Postgres, plus
S3, SFTP, Airflow-log, and archive helpers.

**Profiles.** `--profile {local, dev, prod}` (default `local`) selects both the
Postgres credentials and the S3 side. PG creds come from env vars with the
matching prefix — `{LOCAL,DEV,PROD}_HOST`, `_USER`, `_PASSWORD` required,
`_PORT`/`_DATABASE` optional (defaults 5432/`postgres`) — loaded via direnv.
S3: `local` targets MinIO (`localdev` bucket); `dev`/`prod` use the named
`~/.aws/credentials` profiles (`delphi-etl-development`/`-production`) against
`delphi-source-stash-test` / `delphi-data-ops-s3-production`, clearing any
MinIO-pointing `AWS_*` env vars first (see `PROFILE_AWS`).

**NEVER touch the dev or prod profiles without being explicitly asked to do so.**

```sh
# Inspect row counts, sizes, and latest report date on the versioned table.
uv run tools/etl_utils.py info --profile local

# List all indexes on the versioned table (with sizes + defs).
uv run tools/etl_utils.py list-indexes --profile dev

# EXPLAIN ANALYZE the current-snapshot read (report_ts_nominal_end IS NULL).
uv run tools/etl_utils.py explain-read-latest --profile prod

# EXPLAIN ANALYZE ASOF reads at Jan 1 of every year 2020-2026 (override with repeated --asof).
uv run tools/etl_utils.py explain-read-asof --profile prod
uv run tools/etl_utils.py explain-read-asof --asof 2023-06-01 --asof 2024-06-01

# EXPLAIN ANALYZE full version history for a single geo_value.
uv run tools/etl_utils.py explain-read-history --geo-value CA --profile dev

# EXPLAIN ANALYZE each step of an ingest run against a long load table (tx rolled back).
uv run tools/etl_utils.py bench-write --profile local
uv run tools/etl_utils.py bench-write --no-use-ctid  # try ingest-update2.sql (PK lookup)

# Benchmark the previous_version join with vs without ctid (covering-index candidate).
uv run tools/etl_utils.py bench-previous-version --profile local

# Break down versioned + audit table sizes (heap/toast/indexes/tuples).
uv run tools/etl_utils.py size-breakdown --profile dev

# VACUUM ANALYZE versioned + audit tables.
uv run tools/etl_utils.py vacuum --profile local

# Grant SELECT (incl. future tables) on {dag_id}_versioned + versioning to a role (default cast_api_read).
uv run tools/etl_utils.py grant-permissions nssp --profile dev
uv run tools/etl_utils.py grant-permissions claims_data --role cast_api_read --profile prod

# Server-side copy of a database via CREATE DATABASE ... TEMPLATE (for isolated testing).
uv run tools/etl_utils.py copy-db --source postgres --target versioning_testing --profile local

# Migrate low-cardinality VARCHAR columns (signal/geo_type/fill_method) to ENUMs.
uv run tools/etl_utils.py migrate-enum --profile local

# Cast a long load table's key columns to match the versioned table's ENUM types.
uv run tools/etl_utils.py cast-long-table --profile local

# Swap the partial open-versions index for a covering (INCLUDE) variant.
uv run tools/etl_utils.py migrate-covering-index --profile local

# Dump/restore versioned + pipeline + long tables via docker pg_dump (local docker only).
uv run tools/etl_utils.py dump --long-table claims_data.long_outpatient_ov__2021_10_18t19_51
uv run tools/etl_utils.py load --db versioning_testbed

# Dump any single table to parquet.
uv run tools/etl_utils.py dump-table sleepcycle.sleepcycle_long_20260624t232915 --profile local

# Dry-run drop dated snapshot tables older than YYYYMMDD (--no-dry-run to actually drop).
uv run tools/etl_utils.py nuke-snapshots 20240101 --profile local
uv run tools/etl_utils.py nuke-snapshots 20240101 --schema claims_data --profile dev --no-dry-run

# Dry-run delete run_queue entries before a given YYYYMMDDTHHMM (add --no-dry-run to actually delete).
uv run tools/etl_utils.py dequeue 20260101T0000 --profile local

# Vendor SFTP helpers (use CLAIMS_* env vars, not the profile system).
uv run tools/etl_utils.py sftp-list --n 20
uv run tools/etl_utils.py sftp-list-date 2026-03-15
uv run tools/etl_utils.py sftp-download <filename>

# Compare Parquet file sizes under different sort orders (NSSP CSV via DuckDB + minio).
uv run tools/etl_utils.py parquet-sort-bench
uv run tools/etl_utils.py parquet-sort-bench --s3-uri s3://localdev/nssp/<date>/<file>.csv.gz

# List objects in the delphi S3 bucket mapped to a profile (see PROFILE_AWS).
uv run tools/etl_utils.py list-delphi-buckets --profile prod
uv run tools/etl_utils.py list-delphi-buckets nssp/20250613/ --profile dev

# Check unique buildnumber values across a directory of NSSP csv.gz snapshots.
uv run tools/etl_utils.py check-buildnumber tools/nssp_raw_data/organized_data

# Read a CSV / CSV.gz / Parquet from the profile's S3 bucket via polars (extension dispatched).
uv run tools/etl_utils.py read-s3-file quartz-stash/flu/2026_04_16_16_19/fakequartzdata.csv --profile local
uv run tools/etl_utils.py read-s3-file nssp/20260318/pull_data.csv.gz --profile prod
uv run tools/etl_utils.py read-s3-file geomap/geomapper_crosswalk.parquet --schema --profile dev

# Single-key S3 transfer to/from the profile's bucket.
uv run tools/etl_utils.py s3-download nssp/20260318/pull_data.csv.gz /tmp/pull.csv.gz --profile dev
uv run tools/etl_utils.py s3-upload /tmp/pull.csv.gz nssp/20260318/pull_data.csv.gz --profile dev

# List keys under the profile's bucket; supports fnmatch globs.
uv run tools/etl_utils.py s3-list-keys 'nssp/*/*' --profile local

# rsync-style sync between local dirs and '<profile>:<prefix>' S3 locations.
uv run tools/etl_utils.py s3-sync tests/data/full/geomap local:geomap/
uv run tools/etl_utils.py s3-sync dev:nssp/ /tmp/nssp-mirror --delete

# Fetch task instance timings from the Astronomer deployment (needs ASTRO_FORECASTING_DEPLOY_TOKEN).
uv run tools/etl_utils.py astro-task-timings claims_data \
  make_versioning_tasks.versioning_ingest_task --limit 200

# List non-idle queries on the target Postgres (wait events, duration, truncated SQL).
uv run tools/etl_utils.py read-postgres-queries --profile local

# Run ad-hoc SQL on the target Postgres (rolls back unless --write; '-' reads stdin).
uv run tools/etl_utils.py execute-on-postgres 'SELECT COUNT(*) FROM nssp_versioned.main' --profile dev

# Dry-run / kill active queries on the target Postgres (dry run default, --no-dry-run to terminate).
uv run tools/etl_utils.py kill-postgres-queries --profile dev --pid 5232
uv run tools/etl_utils.py kill-postgres-queries --profile prod --like '%claims_data%' --no-dry-run

# Fail all running DAG runs + tasks for a DAG and kill matching queries (local airflow metadata DB).
uv run tools/etl_utils.py nuke-runs nssp

# Extract 'SQL completed' step timings from dag-processor logs into CSV.
uv run tools/etl_utils.py extract-timings nssp --output timings.csv

# Extract table_stats (row counts + byte sizes) from dag-processor logs into CSV.
uv run tools/etl_utils.py extract-table-stats claims_data --output stats.csv

# Sanity-check a gzip file line count.
uv run tools/etl_utils.py count-lines path/to/file.csv.gz

# Preview get_relevant_file_dicts output against the live SFTP listing.
uv run tools/etl_utils.py check-time-windows --start-date 2024-01-01 --end-date 2024-04-01
```

`crosswalk-sync` is documented under §Geo Crosswalk below; `dedup-archive` and
`merge-archives` under the NHSN/NSSP raw-data archive sections.

## Deploy Development

A local pipeline integration testing tool. It triggers a backfill for each pipeline whose code has changed since the last commit and checks to make sure that the entire pipeline (so both the asset generators and consumers if they use assets) finish successfully.
Run it with `uv run tools/deploy_development.py local-run --verbose --all`, or see `uv run tools/deploy_development.py --help` for more options.

Requirements:
To run locally, you need

- the geomapper to have run,
- every non-deprecated, non-under construction indicator DAG to be active,
- the minio bucket needs to contain the raw data files for `2024-09-13`, or whatever date is set for that pipeline in `dags/common/utils/constants.py`.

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

The build also reads `geomap/census_regions_divisions.csv` from the bucket and
fetches a few public GitHub/SEER tables over the network, caching a verbatim
copy of each under `geomap/sources/` on first fetch (set the DAG's
`refresh_source_cache` param to re-fetch when upstream changes).

To sync the crosswalk inputs between the local dir and the buckets, use the
`crosswalk-sync` command in `etl_utils.py`:

```sh
# upload (default): fan out to every non-local profile
uv run tools/etl_utils.py crosswalk-sync --no-dry-run
# or target specific profiles (repeat the flag)
uv run tools/etl_utils.py crosswalk-sync --profile local --no-dry-run
uv run tools/etl_utils.py crosswalk-sync --profile dev --profile prod --no-dry-run

# download: pull the full geomap/ prefix into tests/data/full/geomap (default source: dev bucket)
uv run tools/etl_utils.py crosswalk-sync --download --no-dry-run
uv run tools/etl_utils.py crosswalk-sync --download --profile dev --no-dry-run
```

Upload pushes only the inputs (never the parquet outputs the DAG writes) and
backs up each bucket's `geomap/` prefix to a timestamped dir first. Download
mirrors the *entire* prefix (inputs, parquets, `sources/`) into the local dir,
creating it if needed.

## Generate Versioning Test Cases

This tool generates versioning test case CSV files from declarative scenario definitions.
These are used by `tests/common/test_versioning_scenarios.py`.

```sh
# Generate all test scenarios into 'tests/data/full/versioning'.
uv run tools/generate_test_cases.py
# See options.
uv run tools/generate_test_cases.py --help
```

## Visualize Versioning Test Data

This tool creates a plotly visualization showing:

- X-axis: Source timestamp (when data claims to be from)
- Y-axis: Pipeline timestamp (when we learned about it)
- Scatter points: Individual insertions (forward data on diagonal, patches above)
- Horizontal bars: Version ranges resulting from insertions
- Subplots per key, with hover info showing details

```sh
uv run tools/visualize_versioning.py --help
```

You can use the tool to visualize the test cases generated by the `generate_test_cases.py` tool.
For instance:

```sh
uv run tools/generate_test_cases.py generate -s split_right
uv run tools/visualize_versioning.py tests/data/full/versioning/split_right tests/data/full/versioning/split_right/expected_timeline.csv split_right.html
open split_right.html
```

## NHSN Raw Data Archive CLI

This tool builds an NHSN raw data archive from two sources and reorganises them
into a consistent layout for the ETL pipeline.

### Data Sources

Two main sources:

- **Prod-server backup** — flat files named `YYYYMMDD[_prelim].{csv.gz,parquet}` with 4 columns (`weekendingdate`, `jurisdiction`, `totalconfc19newadm`, `totalconfflunewadm`). To download the prod-server backup (assumes `delphiProdServer` is your ssh alias), run this from the `epidata-etl` folder:
```sh
mkdir -p tools/nhsn_raw_data/prod_archive
rsync -avz -e 'ssh -c aes256-gcm@openssh.com -o Compression=no' \
    delphiProdServer:/common/covidcast/source_backup/nhsn/ \
    tools/nhsn_raw_data/prod_archive
```

- **Forecasting-team S3 bucket** — timestamped parquet snapshots named `nhsn_data_raw_YYYY-MM-DD_HH-MM-SS[_prelim].parquet` with a richer schema (the 4 prod columns plus additional fields). To download the S3 bucket data, run this from the `epidata-etl` folder::
```sh
env -u AWS_ENDPOINT_URL -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN \
    aws --profile delphi-forecasting-team-data s3 cp \
    "s3://forecasting-team-data/" "tools/nhsn_raw_data/bucket_data" \
    --recursive --exclude "*" --include "nhsn_data_raw*"
```

### File Structure

Note that the `nhsn_raw_data` directory is .gitignored (the archive can be several GB).

```sh
nhsn_cli.py
nhsn_raw_data
│   # inputs
├── bucket_data/                   # Raw parquet snapshots from the forecasting-team S3 bucket
├── prod_archive/                  # Raw backup files copied from the prod server
│   # generated outputs
├── organized_data/                # Unified output, structured as:
│   └── YYYYMMDD/
│       └── [main|prelim]_YYYYMMDDTHHMMSS.{parquet,csv.gz}
└── manifest.csv                   # Maps each organized_data file to its source (prod/bucket)
```

Prod files use `T000000` as a placeholder timestamp since they carry no time component.
Bucket files preserve the original capture timestamp.

### Commands

| Command | Description |
|---|---|
| `format-prod-archive` | Convert prod-server backup files into `organized_data/` |
| `format-archive` | Convert S3 bucket snapshots into `organized_data/` |
| `upload` | Back up remote and sync `organized_data/` to a target S3 bucket |
| `geo-stability` | Report which jurisdiction keys are present across all versions |

For full option details: `uv run tools/nhsn_cli.py <command> --help`

#### Dedup behaviour

Dedup is shared across pipelines: `tools/etl_utils.py dedup-archive`. Files from the two sources can overlap in date coverage
but differ in schema; `dedup-archive` compares files on their common columns and, when
they match, keeps the file with more columns (richest) at the earliest observation date.
It defaults to `--dry-run`; pass `--no-dry-run` to apply changes.

```sh
uv run tools/etl_utils.py dedup-archive tools/nhsn_raw_data/organized_data --no-dry-run
```

#### Upload behaviour

`upload` takes a target (`development`, `production`, or `both`) and:

1. Downloads the current remote `nhsn/` prefix to `tools/nhsn_raw_data/remote_backup_TIMESTAMP/` as a local safety copy.
2. Aborts if the backup download fails — the remote is never touched.
3. Syncs `organized_data/` to `s3://{bucket}/nhsn/` with `--delete`, so the remote is an overwrite.

The command strips `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` from the subprocess environment so it targets the actual S3 bucket rather than a local MinIO instance.

To restore from the backup: `env -u AWS_ENDPOINT_URL -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN aws s3 sync tools/nhsn_raw_data/remote_backup_TIMESTAMP/ s3://{bucket}/nhsn/`


### Usage


The recommended run order is:

```sh
uv run tools/nhsn_cli.py format-prod-archive --no-dry-run
uv run tools/nhsn_cli.py format-archive --no-dry-run
uv run tools/etl_utils.py dedup-archive tools/nhsn_raw_data/organized_data --no-dry-run
# Dry-run first to preview what will be uploaded
uv run tools/nhsn_cli.py upload development
uv run tools/nhsn_cli.py upload development --no-dry-run
uv run tools/nhsn_cli.py upload production --no-dry-run
```

The `upload` command downloads the existing remote `nhsn/` prefix to
`tools/nhsn_raw_data/remote_backup_TIMESTAMP/` before syncing.
To restore: `env -u AWS_ENDPOINT_URL -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN aws s3 sync tools/nhsn_raw_data/remote_backup_TIMESTAMP/ s3://bucket/nhsn/`

## NSSP Raw Data Archive CLI

This tool builds an NSSP raw data archive from three sources and reorganises them
into a consistent layout for the ETL pipeline.

### Data Sources

Three main sources:

- **Prod-server backup** — weekly `YYYYMMDD.csv.gz` snapshots scraped from the
  [Socrata CDC Data Repository](https://data.cdc.gov/Public-Health-Surveillance/NSSP-Emergency-Department-Visit-Trajectories-by-St/rdmq-nq56)
  and stored on our prod server. To download (assumes `delphi.prod` is your prod server ssh alias), run this from the `epidata-etl` folder::
```sh
mkdir -p tools/nssp_raw_data/prod_archive
rsync -avz -e 'ssh -c aes256-gcm@openssh.com -o Compression=no' \
    delphi.prod:/common/covidcast/source_backup/nssp/ \
    tools/nssp_raw_data/prod_archive
```

- **CovidCast indicators backup** — an additional set of weekly `YYYYMMDD.csv.gz` snapshots
  with the same schema as the prod backup, covering a partially overlapping date range. To download, run this from the `epidata-etl` folder:
```sh
mkdir -p tools/nssp_raw_data/covidcast_indicators_backup
rsync -avz -e 'ssh -c aes256-gcm@openssh.com -o Compression=no' \
    delphiProdServer:/common/covidcast/source_backup/nssp_covidcast_indicators \
    tools/nssp_raw_data/covidcast_indicators_backup
```

- **GitHub archive** — timestamped CSV and Parquet snapshots from the
  [Covid-19 Forecast Hub GitHub repo](https://github.com/CDCgov/covid19-forecast-hub/tree/main/auxiliary-data/nssp-raw-data),
  fetched automatically by `fetch-github`. These have a richer schema than the prod/covidcast sources.

### File Structure

Note that the `nssp_raw_data` directory is .gitignored (the archive is 1-3GB in size).

```sh
nssp_cli.py
nssp_raw_data
│   # inputs (must be populated manually or via CLI)
├── prod_archive/                          # Weekly csv.gz snapshots from the prod server
├── covidcast_indicators_backup/           # Weekly csv.gz snapshots from the CovidCast backup
├── github_archive/                        # Raw CSV/Parquet snapshots fetched from GitHub
│   # generated outputs
├── organized_data/                           # Unified archive; all three sources written here directly
│   └── YYYYMMDD/
│       └── {socrata,github}_YYYYMMDDTHHMMSS.{csv.gz,parquet}
├── manifest.csv                           # Maps each nssp_joined file to its source (prod/covidcast/github)
├── nssp_column_set_analysis.json          # Output of analyze-nssp: column set changes over time
├── nssp_row_counts.png                    # Output of analyze-nssp: row counts over time
└── nssp_schema_analysis.json             # Output of analyze-nssp: schema changes over time
```

### Commands

| Command | Description |
|---|---|
| `fetch-github` | Download all historical versions of NSSP files from the GitHub repo |
| `process-prod` | Convert prod-server backup files directly into `organized_data/` |
| `process-covidcast-indicators` | Convert CovidCast indicators backup files directly into `organized_data/` |
| `process-github` | Convert GitHub archive files directly into `organized_data/` |
| `do-all` | Run fetch-github and all three process commands |
| `prune` | Delete stale and corrupted files from date directories that hold more than one file |
| `upload` | Back up remote and sync `organized_data/` to a target S3 bucket |
| `analyze-nssp` | Analyse column/schema changes and plot row counts over time |
| `geo-stability` | Report which geography keys are present across all versions |

For full option details: `uv run tools/nssp_cli.py <command> --help`

#### Dedup behaviour

Dedup is shared across pipelines: `tools/etl_utils.py dedup-archive`. Files from overlapping date ranges often have identical
content; `dedup-archive` hashes each file's data (numeric columns normalised so
string- vs numeric-typed copies match) and, within a set of duplicates, keeps the
richest copy at the earliest date. It defaults to `--dry-run`; pass `--no-dry-run` to apply.

#### Prune behaviour

`prune` makes the archive safe for a backfill that loads all files (`load_all_files=True`).
All files in one date directory share a `report_ts_nominal`, so each file must hold current, valid data for that date.
`prune` looks only at date directories that hold more than one file, and deletes a file if:

- **corrupted**: a row key (`week_end`, `geography`, `county`, `fips`, `hsa_nci_id`, `trend_source`) occurs more than once.
- **stale**: its latest `week_end` is older than the latest `week_end` of another file in the same directory.
  For example, a pull that ran before CDC published the new build.

Files that have the same latest week are kept, even if their columns are different.
For example, a GitHub file (with ARI) and a Socrata file (with the smoothed signals) from the same build are both kept.
Do not use `buildnumber` to find stale files: CDC sometimes increments it before the data changes.
It defaults to `--dry-run`; pass `--no-dry-run` to apply.

#### Upload behaviour

`upload` takes a target (`local`, `development`, `production`, or `both`) and:

1. Downloads the current remote `nssp/` prefix to `tools/nssp_raw_data/remote_backup_TIMESTAMP/` as a local safety copy.
2. Aborts if the backup download fails — the remote is never touched.
3. Syncs `organized_data/` to `s3://{bucket}/nssp/` with `--delete`, so the remote is an overwrite.

Both the backup and the upload run `tools/etl_utils.py s3-sync`.
The targets map to the `etl_utils.py` profiles, which select the buckets that the pipeline reads:

| Target | Profile | Bucket |
|---|---|---|
| `local` | `local` | `localdev` (MinIO) |
| `development` | `dev` | `delphi-source-stash-test` |
| `production` | `prod` | `delphi-data-ops-s3-production` |

`s3-sync` compares file content (size and ETag/md5), not modification times, so a freshly downloaded archive does not cause every file to upload again.
It also handles credentials: for dev/prod it clears the MinIO `AWS_*` variables and uses the AWS profile.
The dry run lists each add, update, and delete.

To restore from the backup: `uv run tools/etl_utils.py s3-sync tools/nssp_raw_data/remote_backup_TIMESTAMP/ prod:nssp/ --delete --no-dry-run`

### Usage

After downloading the data from prod and covidcast-indicators, the recommended run order is:

```sh
uv run tools/nssp_cli.py process-prod --no-dry-run
uv run tools/nssp_cli.py process-covidcast-indicators --no-dry-run
uv run tools/nssp_cli.py fetch-github
uv run tools/nssp_cli.py process-github --no-dry-run
uv run tools/etl_utils.py dedup-archive tools/nssp_raw_data/organized_data
uv run tools/etl_utils.py dedup-archive tools/nssp_raw_data/organized_data --no-dry-run
uv run tools/nssp_cli.py prune
uv run tools/nssp_cli.py prune --no-dry-run
# Dry-run first to preview what will be uploaded
uv run tools/nssp_cli.py upload development
uv run tools/nssp_cli.py upload development --no-dry-run
uv run tools/nssp_cli.py upload production --no-dry-run
```

There is also the `update-forecasting-archive.sh` script that can be used to
update the archive from the prod S3 buckets. This should be just a one-time
thing needed until our ETL can be relied on to grab raw data files.
