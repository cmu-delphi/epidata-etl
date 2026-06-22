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

## Deploy Development

Primarily intended to be run in a github workflow, specifically `.github/workflows/deploy-development.yml`.
It triggers a backfill for each pipeline whose code has changed since the last commit and checks to make sure that the entire pipeline (so both the asset generators and consumers if they use assets) finish successfully.
To run locally, use `just local-development-cicd`, though for more options see `uv run tools/deploy_development.py --help`.

Requirements:
To run locally, you need

- the geomapper to have run,
- every non-deprecated, non-under construction indicator DAG to be active,
- the minio bucket needs to contain the raw data files for `2024-09-13`, or whatever date is set for that pipeline in `dags/common/utils/constants.py`.

## Geo Crosswalk

Crosswalk parquets are now **built by the geomap manager DAG**, not a local
script. The build logic lives in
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

Dedup is shared across pipelines and now lives in `tools/etl_utils.py` as `dedup-archive`. Files from the two sources can overlap in date coverage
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
| `upload` | Back up remote and sync `organized_data/` to a target S3 bucket |
| `analyze-nssp` | Analyse column/schema changes and plot row counts over time |
| `geo-stability` | Report which geography keys are present across all versions |

For full option details: `uv run tools/nssp_cli.py <command> --help`

#### Dedup behaviour

Dedup is shared across pipelines and now lives in `tools/etl_utils.py` as `dedup-archive`. Files from overlapping date ranges often have identical
content; `dedup-archive` hashes each file's data (numeric columns normalised so
string- vs numeric-typed copies match) and, within a set of duplicates, keeps the
richest copy at the earliest date. It defaults to `--dry-run`; pass `--no-dry-run` to apply.

#### Upload behaviour

`upload` takes a target (`development`, `production`, or `both`) and:

1. Downloads the current remote `nssp/` prefix to `tools/nssp_raw_data/remote_backup_TIMESTAMP/` as a local safety copy.
2. Aborts if the backup download fails — the remote is never touched.
3. Syncs `organized_data/` to `s3://{bucket}/nssp/` with `--delete`, so the remote is an overwrite.

The command strips `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` from the subprocess environment so it targets the actual S3 bucket rather than a local MinIO instance.

To restore from the backup: `env -u AWS_ENDPOINT_URL -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN aws s3 sync tools/nssp_raw_data/remote_backup_TIMESTAMP/ s3://{bucket}/nssp/`

### Usage

After downloading the data from prod and covidcast-indicators, the recommended run order is:

```sh
uv run tools/nssp_cli.py process-prod --no-dry-run
uv run tools/nssp_cli.py process-covidcast-indicators --no-dry-run
uv run tools/nssp_cli.py fetch-github
uv run tools/nssp_cli.py process-github --no-dry-run
uv run tools/etl_utils.py dedup-archive tools/nssp_raw_data/organized_data
uv run tools/etl_utils.py dedup-archive tools/nssp_raw_data/organized_data --no-dry-run
# Dry-run first to preview what will be uploaded
uv run tools/nssp_cli.py upload development
uv run tools/nssp_cli.py upload development --no-dry-run
uv run tools/nssp_cli.py upload production --no-dry-run
```

There is also the `update-forecasting-archive.sh` script that can be used to
update the archive from the prod S3 buckets. This should be just a one-time
thing needed until our ETL can be relied on to grab raw data files.
