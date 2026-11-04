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

## Raw file stamp fixes

Every stamp in a raw S3 key should be a real UTC time (docs/REPORT_TIME.md).
When an archive tool made a stamp up, we fix the key in S3 rather than
special-case it in parsing code. Each fix is a manifest in this directory, next
to the script that generated it. This file records how the made-up stamps were
found, what each manifest does and why, and how to apply one. Audited
2026-10-13 against a listing of the prod bucket (nickel on 2026-10-22).

### Archive tools

These write made-up stamps. They are frozen: later fixes go here as manifests.

| Tool | Stamp |
|---|---|
| `tools/raw_fixes/2026-06-18_nssp_archive.py` | `T090000`, meant as 9am Eastern. Bumps to `T090001` and up on conflicts |
| `tools/raw_fixes/2026-06-12_nhsn_archive.py` (`format_prod_archive`) | `T000000` |
| `tools/raw_fixes/2026-08-31_nchs_backfill.py` | `T000000` |
| `dags/delphi_rvdss/rvdss_backfill_asset.py:84` | `T160000`. Its older output used `T000000` |
| `tools/legacy_data/flusurv_to_pseudo_raw.py:121` | `T000000` |
| `tools/legacy_data/fluview_to_pseudo_raw.py:164`, `fluview_archive_to_raw.py:120` | `T000000`. With `--all-pulls`, `fluview_archive_to_raw.py:102` keeps the archive's own time, zone unknown |

These copy real UTC stamps:

- `2026-06-12_nhsn_archive.py format_archive` copies the forecasting team's file names. These
  are Socrata's `rowsUpdatedAt` in UTC (`build_nhsn_archive.R` and
  `R/data/data_freshness.R:47` in exploration-tooling), so they record when the
  source published, not when we pulled.
- `2026-06-18_nssp_archive.py` (github archive) and `2026-06-26_pophive_archive.py` use the GitHub commit time.

### Made-up stamps found in prod (before the fixes)

| Source | `T000000` | `T090000` | Live (real) stamps begin |
|---|---:|---:|---:|
| fluview | 2854 | 0 | 20260908 |
| nchs_mortality | 791 | 0 | 20260824 |
| rvdss | 457 | 0 | 20261006 |
| flusurv | 424 | 0 | 20260908 |
| nhsn | 136 | 0 | 20241204 |
| nssp | 4 | 70 | 20250613 |
| google_symptoms | 30 | 0 | 20251024 |
| nickel | 2 | 0 | 20260724 |
| quartz | 1 | 0 | 20210601 |

### Per source

Convention and per-source decisions, as applied by the manifests below.

- **Convention.** A made-up stamp should use the time of day the source
  usually publishes, so it's a fair guess for when the release was out. The
  stamp's date doesn't change. For NHSN that's `T150000` UTC (11am Eastern in
  summer, 10am in winter), inside its usual 13:30 to 16:00 UTC publishing
  window. Other datasets publish at different times, so each one needs its own
  time.
- **Rename the keys** in S3 and in `_local/prod_bucket_mirror`.
- **Check order before renaming.** The time of day alone can't say whether a
  made-up file came before or after a real pull on the same date. Settle that
  from the file contents, then pick a stamp that sorts on the right side. Today
  21 folders mix made-up and real stamps (20 NHSN, 1 NSSP). For NHSN, every made-up
  file that shares its date with a live pull turns out to be a copy of a live
  pull, so all 18 are deleted. Each generator checks its renamed stamps against
  the real stamps on the same date and refuses to write a manifest that puts
  them in the wrong order.
- **Freeze the archive tools.** They record how the archives were first built.

By source:

- **NSSP.** The made-up time is `T170000` UTC (noon Eastern in winter, 1pm in
  summer). Live socrata pulls land around noon Eastern: 16:00 to 16:30 UTC in
  summer, 17:10 to 17:50 UTC in winter. `2026-06-18_nssp_archive.py`'s `T090000` meant 9am
  Eastern. The new stamps keep
  the order the old ones had against the two real github pulls that share a
  date (20250613 at 19:13, 20251119 at 17:00:09). github and socrata files write
  the same signals into one version table, so that order matters. The generator
  checks it.
  - Rename the 70 socrata `T090000` files and the socrata `T000000` files on
    20251119 and 20251201.
  - Delete `github_20251119T000000.parquet`. It is the socrata 20251119 release
    in a different export format (socrata column names, fips written as
    `1,001`), filed as github.
  - Delete `socrata_20251205T000000.csv.gz`. It was pulled while socrata was
    replacing the dataset: its first 300,000 rows match the 20251201 release and
    the rest match the 20251205 release. `normalize_nssp_table` keeps only the
    latest `buildnumber`, so ingesting it would load a partial release.
  - Six legacy socrata files sit in a folder one to four days after their
    `buildnumber` (20241123, 20241203, 20241207, 20250203, 20251003, 20260106).
    The prod server pulled them late. Their folders stay as they are.
- **NHSN.** In 17 mixed folders (20260227 to 20260515), the `T000000` copy is
  identical to the live pull on every value. Only `weekendingdate` formatting
  differs (`2026-02-21` vs `2026-02-21T00:00:00.000`). Delete those copies.
  - In 20260225 (prelim), the `T000000` copy is identical to the previous
    week's live pull (`prelim_20260218T162301`). It was fetched before that
    day's release came out, so it adds nothing. Delete it too. The generator
    checks each made-up file against the latest earlier live pull of its kind
    as well as against the live pulls in its own folder.
  - 27 files sit in an earlier folder than their stamp date.
    The archive dedup (`tools/raw_fixes/2026-06-18_archive_dedup_merge.py dedup
    --move-to-earliest`) moved them there. It keeps the
    richest copy of a duplicate set in the set's earliest folder. In the two
    folders checked (20250117, 20260105), the moved file has revised values on
    80 and 15 rows compared with the live pull in the same folder. It is a later
    state of that day's data, not the same file. Keep their stamp dates, which
    are later than the folder, and set the time to `T150000`.
  - Rename the remaining `T000000` files.
- **fluview.** Rename all 2854 `T000000` zips to `T150000` UTC (11am Eastern in
  summer, 10am in winter). No folder mixes made-up and real stamps, and no
  made-up zip has the same sheets as the latest earlier zip of its geo tier, so
  nothing is deleted. Prod has no `--all-pulls` output.
  - Why `T150000`: CDC publishes FluView on Fridays. The live sensor pokes
    hourly and saw the release by 15:00 to 15:30 UTC on three of four Fridays
    (20260911, 20260925, 20261009; 20260918 came at 20:21). In the legacy
    archive (issues 201740 to 202634), the first pull carrying a new issue was
    at 16:00 UTC for almost every issue since 2023, and the pull before it, at
    12:00 or 13:00 UTC, still had the old issue. Before 2023 the first pull was
    mostly at 12:00 to 14:00 UTC.
  - A replay zip's date is the issue's first pull date (the legacy
    `release_date`), but its bytes come from the issue's last complete pull,
    up to a week later. For 7 issues the two differ (`_local/notes/FLUVIEW.md`).
    The stamp still says when the release first came out.
  - Pseudo-raw zips (issues up to 201739) come from the legacy table, so
    nothing records when they were published. They get the same time.
  - The first live pull, `20260908T171229`, has the same sheets as the
    made-up `20260904` zips (issue 202634). It is a real pull, so it stays,
    and versioning finds no changes in it.
- **nchs_mortality.** Rename the made-up files to `T170000` UTC (1pm Eastern
  in summer, noon in winter) and delete the daily repeats. No folder mixes
  made-up and real stamps.
  - Why `T170000`: NCHS updates the dataset on Thursdays. The live sensor pokes
    every 10 minutes and saw the update at 13:20 to 19:35 UTC on seven
    Thursdays (20260827 to 20261008), with a median around 16:50.
  - The 195 `nchs_from_v4` files (20201210 to 20241212, all Thursdays) are
    as-of snapshots built from the legacy table by `2026-08-31_nchs_backfill.py fetch-split`,
    one per legacy issue. All are renamed.
  - The 596 `main` files (20241216 to 20260820) are daily pulls of the
    socrata dataset, one per day. Their `data_as_of` column moves once a
    week, so 525 of them are identical to the file the day before and are
    deleted. The other 71 are the first file carrying each new `data_as_of`
    and are renamed. Most fall on the release day. A few land one to five
    days after it (20250207, 20260224, 20260417), because the daily pull
    missed the release day. So does the first one, 20241216. Their folders
    stay as they are.
  - The live pull `20260824T225110` has the same `data_as_of` as the made-up
    `20260820` file. It is a real pull, so it stays.
- **rvdss.** Rename all 457 `T000000` files to `T160000` UTC (noon Eastern
  in summer, 11am in winter). They are `rvdss_backfill_asset`'s output,
  20150910 to 20240829, one file per legacy `issue` date, holding the rows
  whose latest confirmed issue is that date. 421 fall on a Thursday and most
  of the rest on a Wednesday or Friday. No made-up file shares a folder with
  a live pull (those begin 20261006), and none is identical to the file before
  it, so nothing is deleted.
  - Why `T160000`: PHAC publishes the dashboard on Thursdays or Fridays. On
    20261009 its `RVD_UpdateDate.csv` read `2026-10-09 9:35:6`, with no zone,
    and the sensor (30-minute pokes) pulled the update at 16:27 UTC. That is
    the only live release so far, so the time is a rough guess.
  - `rvdss_backfill_asset` is a DAG, not a frozen tool. It rewrites these
    files from the epidata API on every run, so it writes `T160000` too and a
    rerun overwrites the renamed keys instead of adding midnight copies.
- **flusurv.** Rename all 424 `T000000` files to `T160000` UTC (noon Eastern in
  summer, 11am in winter). They are the legacy pseudo-raw files, 20121102 to
  20260814, one per legacy `release_date`, and 399 of them fall on a Friday.
  Live pulls land on Fridays at 14:51 to 14:55 UTC (10:51 to 10:55 EDT), within
  one 10-minute poke of GRASP updating `loaddatetime`. `T160000` is after that
  in either season. The stamp date stays the folder date, so none of them is a
  late file. No made-up file shares a folder with a live pull (those begin
  20260904), and none is identical to the file before it, so nothing is
  deleted.
- **TODO: quartz.** Parked until the `quartz/` prefix matches in dev and prod
  (the old `quartz/` prefix is still in both buckets). Rename `20220729/covid_20220729T000000` to `T090000` UTC. It is
  the real 20220729 drop: like every drop, it holds the previous day's
  `StorageDate` (07/28). Only its 00:00 time is made up.
  `20220730/covid_20220730T083000` is a byte-identical re-delivery, and
  `20220730T094500` is that day's own drop (07/29 records). The re-delivery
  is a real drop, so it stays. Its records are already in
  `quartz_raw_records`, so its run re-derives the same values and versioning
  finds no changes.
  - Why `T090000`: quartz drops land at 08:26 to 12:53 UTC in the summer
    of 2022, with a median around 09:45. No other drop shares the folder.
- **TODO: nickel.** Parked until the `nickel/` prefix matches in dev and prod
  (the old `nickel/` prefix is still in both buckets).
  - Rename `20260731/pull_data_20260731T000000` to `T150000` UTC (11am
    Eastern in summer, 10am in winter). It is the real 20260731 release,
    uploaded by hand at 17:31 UTC that day, shaped like every live pull.
  - Delete `20260723/pull_data_20260723T000000`. It is a one-year sample
    (reference dates from 2025-07-01, `reference_date` typed as a timestamp)
    uploaded by hand on 20260724, after the first live pull. It is not a
    release, and a rebuild that started from it would bootstrap only one year
    of history.
  - Why `T150000`: the vendor releases on Fridays, and the sensor (10-minute
    pokes) pulled each release between 13:51 and 16:09 UTC, with a median
    around 14:30.
- **TODO: google_symptoms.** Its `T000000` files fall in or near the live
  period (20251009 onward). Find out where they came from before
  renaming. This repo has no google_symptoms DAG. If doing every source at once
  gets to be too much, go one source at a time.

### Manifests

A fix is a CSV manifest in `tools/raw_fixes/`, next to the script that
generated it. Each row is a `rename` or `delete` of one key, with the size and
md5 the generator saw and a reason. The manifest and the script are the record
of what changed in the bucket and why. The archive tools stay as they are.

1. Sync the source into the mirror:
   `uv run tools/etl.py s3 sync prod:nhsn/ _local/prod_bucket_mirror/nhsn --no-dry-run`.
2. Run the generator, e.g. `uv run tools/raw_fixes/2026-10-13_nhsn_stamps.py`,
   and review the CSV.
3. Apply it to the mirror:
   `uv run tools/etl.py s3 apply-manifest <manifest> _local/prod_bucket_mirror --no-dry-run`.
   Without `--no-dry-run` it only prints the plan.
4. Back up the source's prefix in prod, with a README next to it (see
   [Backups](#backups)):
   `uv run tools/etl.py s3 sync prod:nssp/ prod:backups/2026-11-04_nssp_stamps/nssp/ --no-dry-run`.
5. Apply it to prod: the same command as step 3 with `prod:` as the target.

`etl s3 apply-manifest` checks every row before changing anything. A key must still
have its recorded size and md5, and a rename's new key must be free. Rows
already applied count as done, so a rerun is safe. On S3 a rename is a
server-side copy and a delete.

| Date | Manifest | Rows | Applied |
|---|---|---|---|
| 2026-10-13 | `2026-10-13_nhsn_stamps.csv` | 117 renames, 19 deletes | done |
| 2026-10-13 | `2026-10-13_nssp_stamps.csv` | 72 renames, 1 delete | 2026-11-04 |
| 2026-10-13 | `2026-10-13_fluview_stamps.csv` | 2854 renames | 2026-11-04 |
| 2026-10-13 | `2026-10-13_flusurv_stamps.csv` | 424 renames | 2026-11-04 |
| 2026-10-13 | `2026-10-13_nchs_mortality_stamps.csv` | 266 renames, 525 deletes | 2026-11-04 |
| 2026-10-13 | `2026-10-13_rvdss_stamps.csv` | 457 renames | 2026-11-04 |
| 2026-10-14 | `2026-10-14_quartz_stamps.csv` | 1 rename | TODO, parked (see above) |
| 2026-10-22 | `2026-10-22_nickel_stamps.csv` | 1 rename, 1 delete | TODO, parked (see above) |

#### Backups

`etl s3 apply-manifest` makes no backup itself. A rename can be undone from the
manifest, but a deleted file is gone, so step 4 copies the whole prefix to
`backups/<YYYY-MM-DD>_<source>_stamps/<source>/` in the same bucket first (the date
is the day of the copy; the NHSN backup is named `2026-10-13_nhsn_stamps`). Within one
bucket `etl s3 sync` copies server side, so the copy doesn't pass through your
machine. No pipeline reads `backups/`.

Upload a README to `backups/<YYYY-MM-DD>_<source>_stamps/` so anyone browsing the bucket
knows what the copy is:

```markdown
# Backup of nhsn/ before 2026-10-13_nhsn_stamps

The state of `nhsn/` in this bucket just before the manifest
`tools/raw_fixes/2026-10-13_nhsn_stamps.csv` (cmu-delphi/epidata-etl, commit
<hash>) was applied on <date> by <name>. See tools/raw_fixes/README.md.
```

`uv run tools/etl.py s3 put README.md backups/2026-10-13_nhsn_stamps/README.md --profile prod`

To roll back, sync the backup over the source with `--delete`:
`uv run tools/etl.py s3 sync prod:backups/2026-10-13_nhsn_stamps/nhsn/ prod:nhsn/ --delete`.
That also removes anything the pipeline wrote since the backup, so read the dry
run first.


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
