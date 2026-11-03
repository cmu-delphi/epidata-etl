# Raw fixes and historical archive workflows

Everything here is a one-time workflow, kept as a record of how raw files in the
buckets came to be. Nothing runs on a schedule. Each file's date prefix is when it
was last applied; dates before 2026-10 are estimated from shell and git history.
To write a new one, see [AGENTS.md](AGENTS.md).

- `YYYY-MM-DD_<source>_<fix>.{py,csv}`: raw-file fixes applied as manifests with
  `etl s3 apply-manifest`; see [docs/REPORT_TIME.md](../../docs/REPORT_TIME.md).
- `2026-10-19_va_respiratory_split.py`: builds the manifest that moved `va_respiratory/` keys to
  the separate cases and vaccinations prefixes.
- `2026-10-08_claims_fill_method.py`: the batched driver that applied migration 0012
  (claims `fill_method` relabel) to the billion-row claims tables.
- Historical backfills. Each built a source's raw archive once and uploaded it; the
  input data under `tools/` may no longer exist.
  - `2026-06-12_nhsn_archive.py`, `2026-06-18_nssp_archive.py`: NHSN and NSSP archives from prod-server backups,
    forecasting-team buckets and GitHub snapshots, deduped and uploaded. The docs
    below describe the workflow as it was run.
  - `2026-06-18_archive_dedup_merge.py`: the `dedup` run on the NHSN and NSSP archives and on
    the per-bucket mirror in `_local/bucket_merge`, then `merge`, which dropped that mirror's bucket level.
  - `2026-08-31_nchs_backfill.py`: NCHS mortality version history pulled from the prod epidata MySQL.
  - `2026-06-26_pophive_archive.py`: PopHIVE history rebuilt from the PopHIVE/Ingest GitHub commits.
  - `2026-06-26_va_respiratory_grab.py`: VA respiratory files scraped from accesstocare.va.gov.

## NHSN Raw Data Archive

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
env -u AWS_ENDPOINT_URL -u AWS_ENDPOINT_URL_S3 -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN \
    aws --profile delphi-forecasting-team-data s3 cp \
    "s3://forecasting-team-data/" "tools/nhsn_raw_data/bucket_data" \
    --recursive --exclude "*" --include "nhsn_data_raw*"
```

### File Structure

Note that the `nhsn_raw_data` directory is .gitignored (the archive can be several GB).

```sh
tools/nhsn_raw_data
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

For full option details: `uv run tools/raw_fixes/2026-06-12_nhsn_archive.py <command> --help`

#### Dedup behaviour

Dedup is shared across pipelines: `tools/raw_fixes/2026-06-18_archive_dedup_merge.py dedup`. Files from the two sources can overlap in date coverage
but differ in schema; `dedup` compares files on their common columns and, when
they match, keeps the file with more columns (richest) at the earliest observation date.
It defaults to `--dry-run`; pass `--no-dry-run` to apply changes.

```sh
uv run tools/raw_fixes/2026-06-18_archive_dedup_merge.py dedup tools/nhsn_raw_data/organized_data --no-dry-run
```

#### Upload behaviour

`upload` is the same command in `2026-06-12_nhsn_archive.py`, `2026-06-18_nssp_archive.py` and `2026-08-31_nchs_backfill.py`; see the NSSP upload behaviour below.
Backups land in `tools/nhsn_raw_data/remote_backup_TARGET_TIMESTAMP/`.

### Usage


The recommended run order is:

```sh
uv run tools/raw_fixes/2026-06-12_nhsn_archive.py format-prod-archive --no-dry-run
uv run tools/raw_fixes/2026-06-12_nhsn_archive.py format-archive --no-dry-run
uv run tools/raw_fixes/2026-06-18_archive_dedup_merge.py dedup tools/nhsn_raw_data/organized_data --no-dry-run
# Dry-run first to preview what will be uploaded
# --delete removes remote files that dedup dropped locally
uv run tools/raw_fixes/2026-06-12_nhsn_archive.py upload development --delete
uv run tools/raw_fixes/2026-06-12_nhsn_archive.py upload development --delete --no-dry-run
uv run tools/raw_fixes/2026-06-12_nhsn_archive.py upload production --delete --no-dry-run
```

The `upload` command downloads the existing remote `nhsn/` prefix to
`tools/nhsn_raw_data/remote_backup_TIMESTAMP/` before syncing (see the NSSP upload behaviour to restore).

## NSSP Raw Data Archive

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
tools/nssp_raw_data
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

For full option details: `uv run tools/raw_fixes/2026-06-18_nssp_archive.py <command> --help`

#### Dedup behaviour

Dedup is shared across pipelines: `tools/raw_fixes/2026-06-18_archive_dedup_merge.py dedup`. Files from overlapping date ranges often have identical
content; `dedup` hashes each file's data (numeric columns normalised so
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
3. Uploads new and changed files from `organized_data/` to `s3://{bucket}/nssp/`.
   With `--delete` it also removes remote files missing locally, so the remote matches `organized_data/` exactly.

The backup is skipped for `local`. The command is a dry run unless you pass `--no-dry-run`.
The same command (`upload_command` in `tools/etlkit/s3_sync.py`, the code behind `etl s3 sync`) backs `2026-06-12_nhsn_archive.py upload` and `2026-08-31_nchs_backfill.py upload`.
The targets map to the `etl` profiles, which select the buckets that the pipeline reads:

| Target | Profile | Bucket |
|---|---|---|
| `local` | `local` | `localdev` (MinIO) |
| `development` | `dev` | `delphi-source-stash-test` |
| `production` | `prod` | `delphi-data-ops-s3-production` |

The sync compares file content (size and ETag/md5), not modification times, so a freshly downloaded archive does not cause every file to upload again.
It also handles credentials: for dev/prod it clears the MinIO `AWS_*` variables and uses the AWS profile.
The dry run lists each add, update, and delete.

To restore from the backup: `uv run tools/etl.py s3 sync tools/nssp_raw_data/remote_backup_TIMESTAMP/ prod:nssp/ --delete --no-dry-run`

### Usage

After downloading the data from prod and covidcast-indicators, the recommended run order is:

```sh
uv run tools/raw_fixes/2026-06-18_nssp_archive.py process-prod --no-dry-run
uv run tools/raw_fixes/2026-06-18_nssp_archive.py process-covidcast-indicators --no-dry-run
uv run tools/raw_fixes/2026-06-18_nssp_archive.py fetch-github
uv run tools/raw_fixes/2026-06-18_nssp_archive.py process-github --no-dry-run
uv run tools/raw_fixes/2026-06-18_archive_dedup_merge.py dedup tools/nssp_raw_data/organized_data
uv run tools/raw_fixes/2026-06-18_archive_dedup_merge.py dedup tools/nssp_raw_data/organized_data --no-dry-run
uv run tools/raw_fixes/2026-06-18_nssp_archive.py prune
uv run tools/raw_fixes/2026-06-18_nssp_archive.py prune --no-dry-run
# Dry-run first to preview what will be uploaded
# --delete removes remote files that dedup/prune dropped locally
uv run tools/raw_fixes/2026-06-18_nssp_archive.py upload development --delete
uv run tools/raw_fixes/2026-06-18_nssp_archive.py upload development --delete --no-dry-run
uv run tools/raw_fixes/2026-06-18_nssp_archive.py upload production --delete --no-dry-run
```
