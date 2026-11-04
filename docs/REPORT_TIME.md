# Report time

The three timestamps the versioning system records, how each pipeline fills
them, and what cast-api users see. Last updated 2026-10-13.

## Design

There are three timestamps. Two come from the S3 key, and the third, the
pipeline run time, is the wall clock at ingest:

```
nssp/20260417/socrata_20260417T161052.csv.gz
     ^^^^^^^^         ^^^^^^^^^^^^^^^
   release date         Delphi time
 (report_ts_nominal)  (report_ts_actual)
```

| Name | Aka | Meaning | Stored in | Source |
|---|---|---|---|---|
| Release date | `report_ts_nominal`, `source_date` | The day the source released the data. The SCD2 version key | Versioned rows (`report_ts_nominal_start`/`_end`) and `pipeline_runs.report_ts_nominal` | Key folder, at midnight UTC |
| Delphi time | `report_ts_actual`, `delphi_ts` | When Delphi pulled the file. Internal audit only | `report_ts_actual` on versioned rows, audit rows and `pipeline_runs` | Filename stamp, UTC |
| Pipeline run time | `started_at`, `finished_at` | When a pipeline run started and committed its ingest of the file | `pipeline_runs.started_at`, `pipeline_runs.finished_at` | Wall clock in UTC, see [below](#pipeline-run-time-started_at-finished_at) |

The release date and Delphi time come from the key, so a backfill writes the
same values the regular run wrote. The pipeline run time is the only one a
replay changes. Every ingest inserts a new `pipeline_runs` row, and a versioned
row's `pipeline_run_id` points at the latest run that wrote it, so joining on
`pipeline_run_id` gives the most recent ingest of that row.

`report_ts_actual` means the same thing in every table. `ingest-setup.sql` and
`ingest-enrich.sql` both take it from the `report_ts_actual` param.

A patch is a file whose folder names an old release. It collides with that
release's rows (`update_exact_match` in `ingest-enrich.sql`) and overwrites them
instead of splitting the interval. The audit table keeps the old values. Same-day
re-pulls collapse into one version the same way. This matches legacy epidata
`issue`. The cost is that a patch to D pulled on D+3 shows up in an "as of D+1"
query. See [Why the release date](#why-the-release-date).

Some pipelines version on the key stamp instead (`nominal_ts_from_key` in
`dags/common/core/queue_ts.py`; which ones is in
[What each pipeline writes](#release-date-report_ts_nominal)). Each pull is its
own version, including same-day pulls. A file stamped after its folder date is
a late file for that day (see [Late files](#late-files)). The other pipelines
will move to this one source at a time, after their raw file stamps are fixed
(see [Fixing raw file timestamps](#fixing-raw-file-timestamps)). A pipeline
that moves has to be rebuilt from scratch, since its old rows have midnight
nominals and can't be mixed with stamp nominals.

`run_queue` uses neither column. It orders runs by the pull stamp in the key,
read by `queue_ts_from_key` (`dags/common/core/queue_ts.py`), so same-day pulls
ingest in pull order even though they share a release date. The asset side
enqueues under `queue_key` and the pipeline side checks `raw_file_name`. Both
are the same key, so neither side passes a separate timestamp.
`versioning_ingest_task` reads the same stamp as Delphi time.

### Late files

For pipelines that version on the key stamp, `nominal_ts_from_key` picks the
version time from the folder date and the stamp:

| Stamp | `report_ts_nominal` |
|---|---|
| On the folder date | The stamp |
| After the folder date (a late file) | 23:59:59 on the folder date |
| Before the folder date | Error |

`report_ts_actual` always keeps the real stamp, so a late file's audit trail
still shows when we pulled it.

A late file versions after every on-time pull in its folder, since no real
stamp on that date is later than 23:59:59. A query by date sees it as part of
its folder day. A query with a time before 23:59:59 on that day doesn't.

Several late files in one folder all get the same 23:59:59 nominal, so they
behave like same-day pulls under a release-date pipeline. They don't each get
a version. For example, with this folder:

```
nhsn/20250117/main_20250117T120112.parquet  -> 2025-01-17 12:01:12
nhsn/20250117/main_20250118T150000.csv.gz   -> 2025-01-17 23:59:59
nhsn/20250117/main_20250120T150000.csv.gz   -> 2025-01-17 23:59:59
```

- `run_queue` orders by the real stamp, so the 0118 file ingests before the
  0120 file.
- The 0120 file collides with the 0118 file's version (`update_exact_match`)
  and overwrites it in place. Only the last late file's values are visible at
  23:59:59, and the earlier ones survive only in the audit table.
- The overwrite is per row. A row whose value the 0120 file changes takes the
  0120 file's value and stamp. A row it leaves unchanged keeps the 0118 file's
  `report_ts_actual`. A row only in the 0118 file stays, since
  `ingest-delete.sql` isn't wired in.

A late file can also arrive after a later folder's pull. If the 0120 file
above ingests after `nhsn/20250119/main_20250119T150000.csv.gz`, its nominal
(2025-01-17 23:59:59) is older than one already recorded. It goes in as a
patch that splits the existing interval, and `run_versioning_ingest` logs an
out-of-order warning. A rebuild from scratch ingests in stamp order, so this
happens whenever a late file's stamp is later than the next folder's pull.

## Timestamps in keys

`make_asset_result` stamps keys with `pendulum.now(tz="UTC")`. fluview and
va_respiratory build their own stamps, also from `pendulum.now("UTC")`. Quartz's
lake keys take the stash drop folder's time, read as UTC
(`parse_drop_folder` in `quartz_stash_client.py`), so for quartz the stamp is
the drop time, not our pull time. Claims' `source_timestamp_key` is the Vendor
delivery time in UTC. All `report_ts_*` columns are
`TIMESTAMP WITHOUT TIME ZONE` holding UTC.

Archive tools gave many legacy files made-up stamps. See
[Fixing raw file timestamps](#fixing-raw-file-timestamps). `queue_ts_from_key`
reads every stamp as UTC.

Assets pass datetimes to pipelines through the asset event's `extra`, which must
be JSON. `ensure_dag_params` (`helper_functions.py`), which every asset calls
before emitting, turns datetimes into ISO strings. Aware ones become UTC with a
`Z` suffix, and naive ones stay as they are. Fluview's pull asset is the one
emitter that skips it, and it emits only S3 keys.

## Fixing raw file timestamps

Every stamp in a raw file key should be a real UTC time. When an archive tool
made a stamp up, we fix the key in S3 rather than special-case it in parsing
code. Audited 2026-10-13 against a listing of the prod bucket.

### How each asset builds its key

| DAG | Key builder | Folder date | Stamp | UTC |
|---|---|---|---|---|
| nssp, nhsn, nrevss, nndss, nchs_mortality, rvdss, pophive, sleepcycle | `make_asset_result` (`helper_functions.py:300`) | Pull date | Pull time, `pendulum.now(tz="UTC")` | yes |
| fluview | `fluview_asset.py:61`, `:74` | Date of the stamp | `pendulum.now("UTC")` at the sensor poke, shared by all tiers | yes |
| flusurv | `make_asset_result(source_date=...)`, `flusurv_asset.py:117` | GRASP `loaddatetime`, a calendar date with no zone (`grasp_client.py:109`) | Pull time | yes. Folder and stamp can fall on different days |
| nickel | `make_asset_result(source_date=...)`, `nickel_asset.py:144` | SFTP directory name, no zone | Pull time | yes |
| va_respiratory (cases, vaccinations) | `va_respiratory_asset.py` | Upload date | Upload time, `pendulum.now("UTC")` | yes. The filename leads with the VA reference date (`{ref}_{stamp}`) |
| quartz | `build_lake_filename`, `quartz_stash_client.py:115` | Stash drop folder, read as UTC (`:49`) | Same drop time | yes, see below |
| claims | No raw S3 file. `source_timestamp_key`, `claims_utils.py:26` | n/a | Vendor delivery time, `America/Chicago` converted to UTC | yes, apart from the open `CDT` question |

The quartz code only asserts that drop folders are UTC, but the prod stamps
confirm it. Hour 08 UTC shows up every April to October and never December to
February. Quartz drops at a fixed US local time, and the folder name records
that time in UTC. Folder names in local time wouldn't shift with DST.

Archive tools that write made-up stamps:

| Tool | Stamp |
|---|---|
| `tools/raw_fixes/2026-06-18_nssp_archive.py` | `T090000`, meant as 9am Eastern. Bumps to `T090001` and up on conflicts |
| `tools/raw_fixes/2026-06-12_nhsn_archive.py` (`format_prod_archive`) | `T000000` |
| `tools/raw_fixes/2026-08-31_nchs_backfill.py` | `T000000` |
| `dags/delphi_rvdss/rvdss_backfill_asset.py:84` | `T160000`. Its older output used `T000000` |
| `tools/legacy_data/flusurv_to_pseudo_raw.py:121` | `T000000` |
| `tools/legacy_data/fluview_to_pseudo_raw.py:164`, `fluview_archive_to_raw.py:120` | `T000000`. With `--all-pulls`, `fluview_archive_to_raw.py:102` keeps the archive's own time, zone unknown |

Archive tools that copy real UTC stamps:

- `2026-06-12_nhsn_archive.py format_archive` copies the forecasting team's file names. These
  are Socrata's `rowsUpdatedAt` in UTC (`build_nhsn_archive.R` and
  `R/data/data_freshness.R:47` in exploration-tooling), so they record when the
  source published, not when we pulled.
- `2026-06-18_nssp_archive.py` (github archive) and `2026-06-26_pophive_archive.py` use the GitHub commit time.

### Made-up stamps in prod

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

### Plan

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
- **Freeze the tools** above. They record how the archives were first built.
  Later fixes go in `tools/raw_fixes/` as manifests (see below), not in the
  tools.

By source:

- **NSSP.** The made-up time is `T170000` UTC (noon Eastern in winter, 1pm in
  summer). Live socrata pulls land around noon Eastern: 16:00 to 16:30 UTC in
  summer, 17:10 to 17:50 UTC in winter. `nssp_cli.py`'s `T090000` meant 9am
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
    as-of snapshots built from the legacy table by `nchs_cli.py fetch-split`,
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
- **TODO: nickel, google_symptoms, quartz.** Their `T000000` files fall in
  or near the live period: nickel 20260723 and 20260731, google_symptoms
  20251009 onward, quartz 20220729. Find out where they came from before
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
4. Back up the source's prefix in prod, named after the manifest, with a
   README next to it (see [Backups](#backups)):
   `uv run tools/etl.py s3 sync prod:nhsn/ prod:backups/2026-10-13_nhsn_stamps/nhsn/ --no-dry-run`.
5. Apply it to prod: the same command as step 3 with `prod:` as the target.

`etl s3 apply-manifest` checks every row before changing anything. A key must still
have its recorded size and md5, and a rename's new key must be free. Rows
already applied count as done, so a rerun is safe. On S3 a rename is a
server-side copy and a delete.

| Date | Manifest | Rows | Applied |
|---|---|---|---|
| 2026-10-13 | `2026-10-13_nhsn_stamps.csv` | 117 renames, 19 deletes | not yet |
| 2026-10-13 | `2026-10-13_nssp_stamps.csv` | 72 renames, 2 deletes | not yet |
| 2026-10-13 | `2026-10-13_fluview_stamps.csv` | 2854 renames | not yet |
| 2026-10-13 | `2026-10-13_flusurv_stamps.csv` | 424 renames | not yet |
| 2026-10-13 | `2026-10-13_nchs_mortality_stamps.csv` | 266 renames, 525 deletes | not yet |
| 2026-10-13 | `2026-10-13_rvdss_stamps.csv` | 457 renames | not yet |

#### Backups

`s3-apply-manifest` makes no backup itself. A rename can be undone from the
manifest, but a deleted file is gone, so step 4 copies the whole prefix to
`backups/<manifest stem>/<source>/` in the same bucket first. Within one
bucket `s3-sync` copies server side, so the copy doesn't pass through your
machine. No pipeline reads `backups/`.

Upload a README to `backups/<manifest stem>/` so anyone browsing the bucket
knows what the copy is:

```markdown
# Backup of nhsn/ before 2026-10-13_nhsn_stamps

The state of `nhsn/` in this bucket just before the manifest
`tools/raw_fixes/2026-10-13_nhsn_stamps.csv` (cmu-delphi/epidata-etl, commit
<hash>) was applied on <date> by <name>. See docs/REPORT_TIME.md, "Manifests".
```

`uv run tools/etl.py s3 put README.md backups/2026-10-13_nhsn_stamps/README.md --profile prod`

To roll back, sync the backup over the source with `--delete`:
`uv run tools/etl.py s3 sync prod:backups/2026-10-13_nhsn_stamps/nhsn/ prod:nhsn/ --delete`.
That also removes anything the pipeline wrote since the backup, so read the dry
run first.

## What each pipeline writes

### Release date (`report_ts_nominal`)

| Pipeline | Value | Example |
|---|---|---|
| nickel, quartz | Key folder, midnight UTC | `2026-08-19 00:00` |
| va_respiratory (cases, vaccinations) | Upload stamp.| `2026-08-21 20:24:44` |
| sleepcycle | Key stamp, which always falls on the folder date | `2026-10-13 16:27:52` |
| nhsn, nssp, fluview, flusurv, nwss, nchs_mortality, rvdss, pophive, nrevss, nndss | Key stamp. A file stamped after its folder date gets 23:59:59 on the folder date ([Late files](#late-files)) | `2026-09-18 14:03:22`, `2024-12-11 23:59:59` |
| claims (inpatient_adm, outpatient_ov) | Delivery time from the Vendor filename, in UTC | `2020-11-25 20:51` |

Pipeline notes:

- **fluview.** The four geo tier zips of a pull share one stamp, and the
  pipeline versions all three sheet tables on the first key's stamp. Same-day
  pulls are separate versions.
- **sleepcycle.** We pull about six times a day, and each pull is its own
  version. Its keys need no stamp fixes: every prod key's stamp is a real UTC
  pull time on the folder date (checked 2026-10-13).
- **nhsn.** Main and prelim share one version table, `main`. The nowcast
  backfill takes its report dates from `report_ts_nominal_start::date`.
- **nssp.** github and socrata files share one version table, `main`, so a
  same-day github pull and socrata pull are two versions, in stamp order.
- **flusurv.** One version table, `main`. The folder is GRASP's `loaddatetime`
  for live pulls and Delphi's legacy fetch date for the pseudo-raw files. A
  live pull made days after its load date (`20260904/grasp_20260908T174144`)
  versions at 23:59:59 on the load date.
- **nwss.** Every pathogen's files write to the same two version tables,
  `main` and `aux_data`. Both keys include `pcr_target`, so a covid pull and a
  flu pull on the same day are two versions that touch different rows. Its
  keys need no stamp fixes: all 218 prod keys have a real UTC pull time on the
  folder date (checked 2026-10-13).
- **nchs_mortality.** One version table, `main`, shared by the legacy
  `nchs_from_v4` snapshots and the socrata `main` files.
- **pophive.** The legacy files from `pophive_cli.py` carry the GitHub commit
  time in UTC, and live files carry the pull time. Its keys need no stamp
  fixes: all 44 prod keys have a real UTC stamp on the folder date (checked
  2026-10-13). Two pulls on 20260904 are two versions.
- **nrevss.** One version table, `main`. Its keys need no stamp fixes: all 36
  prod keys have a real UTC pull time on the folder date (checked 2026-10-14).
- **nndss.** One version table, `main`. Its keys need no stamp fixes: all 42
  prod keys have a real UTC pull time on the folder date (checked 2026-10-14).
  20260225 has two pulls and 20260331 has three, and each pull is its own
  version.
- **claims.** Claims versions on the delivery stamp. That's where the other
  pipelines are heading, so it stays as it is.

Claims' path for `EDI_AGG_INPATIENT_20201125_1451CDT.csv.gz`:

1. `parse_claims_ftp_filename` (`claims_utils.py`) parses it as
   `2020-11-25 14:51` in `America/Chicago`.
2. `add_asset_metadata` (`claims_asset.py`) sets `report_date` to that zoned
   datetime, and `ensure_dag_params` turns it into `"2020-11-25T20:51:00Z"`.
3. `claims_pipeline` passes that string as `report_ts_nominal`.
4. The versioning SQL casts it to `timestamp`, giving `2020-11-25 20:51:00`.

On the dev database, `report_ts_nominal` matches the UTC stamp in
`raw_file_name` for every claims run, in both DST and standard time.

### Delphi time (versioned `report_ts_actual`)

Every pipeline stores the key's pull stamp. Claims' `source_timestamp_key`
parses too. A pipeline that merges several files into one run (va_respiratory)
must pass a `raw_file_name` whose stamp is the one we want.

### Pipeline run time (`started_at`, `finished_at`)

- **`started_at`.** `ingest-setup.sql` writes `now() AT TIME ZONE 'UTC'` when it
  inserts the `pipeline_runs` row, in its own short transaction.
- **`finished_at`.** `run_versioning_ingest` writes
  `clock_timestamp() AT TIME ZONE 'UTC'` in the transaction that commits the
  data, so a run never reads as finished before its rows are visible. NULL
  means the run is in flight or died before committing. The
  `sweep_unfinished_pipeline_runs` DAG deletes old unfinished runs that no
  versioned row references.

For a live run both are minutes to hours after Delphi time. For a backfill they
fall on the day of the backfill. cast-api uses `MAX(finished_at)` per DAG to
invalidate its metadata cache.

## Deploying

- Make sure no pipeline runs are in flight during the deploy.
- Run the `cleanup_pipeline_runs` DAG, then migration
  `0009_pipeline_runs_started_finished_at.sql`. Older runs stored their ingest
  start in `pipeline_runs.report_ts_actual`, so the migration copies it into
  both `started_at` and `finished_at` and leaves `report_ts_actual` alone.
  Those rows keep ingest time as Delphi time, matching the versioned rows they
  wrote, until a backfill replaces them.
- Sleepcycle: rebuild from scratch.
- va_respiratory: move the raw keys to the new layout and rebuild from scratch.
- NHSN: apply `tools/raw_fixes/2026-10-13_nhsn_stamps.csv` to prod, then
  rebuild NHSN from scratch. Old rows have midnight nominals, so they can't be
  mixed with stamp nominals.
- NSSP: apply `tools/raw_fixes/2026-10-13_nssp_stamps.csv` to prod, then
  rebuild NSSP from scratch, for the same reason. Until the manifest is
  applied, the legacy `T090000` stamps read as 09:00 UTC.
- fluview: apply `tools/raw_fixes/2026-10-13_fluview_stamps.csv` to prod, then
  rebuild fluview from scratch, for the same reason. Until the manifest is
  applied, replay zips version at midnight.
- flusurv: apply `tools/raw_fixes/2026-10-13_flusurv_stamps.csv` to prod, then
  rebuild flusurv from scratch, for the same reason.
- nwss: rebuild from scratch, for the same reason.
- nchs_mortality: apply `tools/raw_fixes/2026-10-13_nchs_mortality_stamps.csv`
  to prod, then rebuild nchs_mortality from scratch, for the same reason.
- rvdss: apply `tools/raw_fixes/2026-10-13_rvdss_stamps.csv` to prod, then
  rebuild rvdss from scratch, for the same reason.
- pophive: rebuild from scratch, for the same reason.
- nrevss: rebuild from scratch, for the same reason.
- nndss: rebuild from scratch, for the same reason.

## What cast-api users see

cast-api serves `report_ts_nominal` as `report_time` and doesn't expose
`report_ts_actual`.

cast-api serves every stored midnight as noon UTC, e.g. `2025-10-03T12:00:00Z`.
A bare midnight is an instant, and a client that converts it to US local time
gets the day before. Noon keeps the date in every zone from UTC-12 to UTC+11.
Filters compare bounds against the served time and rewrite them onto the raw
column. Non-midnight stamps (claims) pass through unchanged as UTC instants.
Details are in cast-api's `docs/time-filters.md`, under "Noon serving".

Date bounds on `report_time_query` and `snapshot_date` compare whole days, so
they select the right releases for every source. Intraday bounds imply
precision release-date sources don't have. `<=2026-08-19T10:00Z` matches a
release pulled at 16:13 UTC, which is lookahead for clients that pass sub-day
bounds.

No client gets wrong data values. What can go wrong is the date a client
displays and the precision the timestamp implies.

## Open questions

- **Claims' `CDT` suffix.** Filenames say `CDT` year-round, but
  `America/Chicago` applies CST in winter, so winter stamps may be an hour off.
- **Claims' `report_date` handling.** `normalize_claims` and
  `shrink_melted_table` (`claims_tasks.py`) call
  `report_date.format("YYYY-MM-DD")`, but `report_date` arrives as a string, so
  `str.format` returns the full `2020-11-25T20:51:00Z` unchanged. The SQL works
  only because Postgres casts it to the date `2020-11-25`. A plain date parse
  would make that explicit.
- **Stored representation.** cast-api moves midnight to noon at serving time.
  We could store noon instead, or migrate the `report_ts_nominal*` columns to
  `DATE` so the version key can't hold a time of day. This only matters if we
  migrate old rows, so it waits for that. If we do both, pick the
  representation first, so each pipeline changes its stamp once and the big
  tables get rewritten once. After that, cast-api can serve `report_time` as a
  date and expose `report_ts_actual` as Delphi time.

## Why the release date

Decided 2026-09-23. Partly reversed 2026-10-13: pipelines are moving to the key
stamp one at a time (see [Design](#design)). The reasons below still hold for
the pipelines that haven't moved yet.

**Release date (chosen).** Day resolution. Patches overwrite their release in
place, and same-day re-pulls collapse into one version. As-of queries rewrite
history for patches, as legacy did.

**Delphi time.** Use the filename stamp everywhere. A pull could only open
intervals at its own pull time, so it would never change what an earlier
interval says. A patch to D pulled on D+3 splits at D+3, and "as of D+1" returns
the pre-patch value. We rejected it because the stamp is our pull time, not the
source's publish time, and some legacy stamps are made up or Eastern. Keying
intervals on it would claim precision about something users don't care about,
and would need a stamp audit first.

**Both.** The chosen design pairs the release date in `report_ts_nominal` with
Delphi time in `report_ts_actual`. Every row already has the column, so
filling it with Delphi time costs little. It doesn't give interval
boundaries. A patch to D still overwrites D's rows in place, but the row's
`report_ts_actual` then reads D+3, which makes the rewrite visible.
