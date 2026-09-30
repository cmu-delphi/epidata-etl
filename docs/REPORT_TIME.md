# Report time

What `report_ts_nominal` and `report_ts_actual` are meant to hold, where
pipelines and stored data deviate, what that does to cast-api users, and what we
fixed. Started 2026-09-23 as an NSSP audit, after cast-api began serving
`report_time` as a UTC datetime on 2026-09-22. Updated 2026-09-30.

## Intended design

Every S3 key carries both times the versioning system needs:

```
nssp/20240418/socrata_20240418T090000.csv.gz
     ^^^^^^^^         ^^^^^^^^^^^^^^^
  report_ts_nominal   report_ts_actual
```

| Column | Meaning | Source |
|---|---|---|
| `report_ts_nominal` | Release date: which release the file is. The SCD2 version key | Key folder (`source_date`), at midnight UTC |
| `report_ts_actual` | Acquisition time: when Delphi pulled the file. Internal audit only | Filename stamp (`delphi_ts`), UTC |

Both come from the key, so a backfill writes exactly what the regular run wrote.
A patch is a file whose folder names an old release. It collides with that
release's rows (`update_exact_match` in `ingest-enrich.sql`) and overwrites them
instead of splitting the interval; the audit table keeps the old values. This
matches legacy epidata `issue`. The cost: a patch to D pulled on D+3 shows up in
an "as of D+1" query.

`run_queue` doesn't use either column. It orders runs by the pull stamp in the
key (`dags/common/core/queue_ts.py`), so same-day pulls ingest in order even
when they share a release date. `versioning_ingest_task` reads the same stamp
into `report_ts_actual`.

See [Options considered](#options-considered) for why the version key is the
release date and not the pull time.

## Where pipelines deviate

### `report_ts_nominal`

What each pipeline writes for new runs:

| Pipeline | Value written | Example |
|---|---|---|
| nhsn, nssp, nwss, nrevss, nndss, rvdss, nickel, pophive, flusurv, nchs_mortality, quartz | Release date, midnight UTC (intended) | `2026-08-19 00:00` |
| sleepcycle, fluview | Release date (the key folder), midnight UTC. Rows from before the switch hold the pull time, e.g. `2026-08-19 16:13` | `2026-08-19 00:00` |
| va_respiratory | Date of the upload stamp, midnight UTC. The folder is the reference date, not the release. Rows from before the switch hold the upload time, e.g. `2026-08-19 14:02` | `2026-08-19 00:00` |
| claims (inpatient_adm, outpatient_ov) | Delivery time from the Vendor filename, converted to UTC | `2020-11-25 20:51` |

Record each switch date here, so readers know which format a row has:

| Pipeline | Switched to release date |
|---|---|
| sleepcycle | not yet deployed |
| fluview | not yet deployed |
| va_respiratory | not yet deployed |

Claims parses as Chicago wall time and is converted to UTC before the asset
event is emitted. Path for `EDI_AGG_INPATIENT_20201125_1451CDT.csv.gz`:

1. `parse_claims_ftp_filename` (`claims_utils.py`) parses it as
   `2020-11-25 14:51` in `America/Chicago`.
2. `add_asset_metadata` (`claims_asset.py`) sets `report_date` to that zoned
   datetime, and `ensure_dag_params` (`helper_functions.py`) turns it into the
   UTC string `"2020-11-25T20:51:00Z"` for the event's `extra`.
3. `claims_pipeline` reads that string and passes it as `report_ts_nominal`.
4. The versioning SQL casts it to `timestamp`: `2020-11-25 20:51:00`, UTC.

Verified on the dev database: `report_ts_nominal` matches the UTC stamp in
`raw_file_name` for every claims run, in both DST and standard time. Those runs
predate `ensure_dag_params` doing the conversion; Airflow's msgpack encoder
(`airflow/sdk/execution_time/comms.py`) produced the same string, since it
encodes an aware datetime as a UTC instant. Open question: suffixes say `CDT` year-round, but `America/Chicago` applies CST
in winter, so winter stamps may be an hour off.

The split comes from how each pipeline was written, not from the sources. Within
a pipeline, regular runs and backfills agree, since both read the key.

### `report_ts_actual`

New runs of every pipeline store the key's pull stamp. Rows from before the
switch hold the ingest time (`pendulum.now()` in `versioning_ingest_task`).
Prod history was seeded by backfill, so those rows carry their backfill date
instead of their pull time.

| Switched to key stamp |
|---|
| not yet deployed |

### Other findings from the audit

- **Legacy stamps are mixed.** NSSP's legacy socrata files have a made-up
  `T090000` meant as 9am Eastern: 70 files, 20240418 to 20260116. Live socrata
  pulls start 20251230, so the two interleave for three weeks. Four files from
  Nov to Dec 2025 (socrata 20251119, 20251201, 20251205; github 20251119) are
  stamped `T000000`, midnight UTC. `queue_ts_from_key` reads `nssp/.../socrata_`
  stamps of exactly `T090000` dated on or before 20260116 as `America/New_York`,
  so they become 13:00 or 14:00 UTC. Rows ingested before that rule (or before the NSSP
  backfill rerun) read them as 09:00 UTC. Some other legacy files may carry
  Eastern stamps. Live pulls are UTC.
- **Key stamps are UTC by construction.** `make_asset_result` stamps keys with
  `pendulum.now(tz="UTC")`. Before
  that they relied on Astro containers running `TZ=Etc/UTC`. All `report_ts_*`
  columns are `TIMESTAMP WITHOUT TIME ZONE`.

## Effect on stored data

- **Release-date pipelines are correct.** In the local ledger, NSSP has 163 runs
  per versioned table over 154 release dates. Every nominal is midnight, and every
  one matches its key folder. The 7 dates with more than one file collapse into
  one version as designed. None are patches.
- **Pre-switch rows of the deviating pipelines have more versions than intended,
  not wrong values.** Pull-time keys split intervals on same-day re-pulls instead
  of collapsing them. Values and ordering are right. After the switch these
  tables mix pull-time and midnight stamps.
- **Pre-switch `report_ts_actual` is ingest time.** Nothing reads it except as a
  tie-break in `ingest-setup.sql`'s `next_pipeline` CTE (`ORDER BY
  report_ts_nominal ASC, report_ts_actual DESC`), and that CTE returns only
  `report_ts_nominal`, so the tie-break can't change its result.

## Consequences for users

cast-api serves `report_ts_nominal` as `report_time` and doesn't expose
`report_ts_actual`, so only the nominal side reaches users.

- **Midnight reads as the day before in US time.** `2025-10-03T00:00:00Z` is an
  instant. A client that converts it to US local time and takes the date gets
  Oct 2. This affects every release-date source, which is most of them. cast-api
  mitigates it (step 1 below).
- **Filters are right.** Date bounds on `report_time_query` and `snapshot_date`
  compare against whole days, so they select the correct releases for every
  source.
- **Intraday bounds imply precision we don't have.** For release-date sources an
  intraday filter like `<=2026-08-19T10:00Z` matches a release pulled at 16:13 UTC.
  That's lookahead, though only for clients that pass sub-day bounds.

Nobody gets wrong data values. The damage is to the date a client displays and
to the precision the timestamp implies.

## Fix plan

Scope: fix what the DAGs write going forward. Stored history is not migrated.
The read-side mitigations (cast-api noon serving, client-side date handling)
cover the mixed stamps, and a migration of the large versioned tables isn't
worth the time now.

### 1. Done: serve midnight at noon (cast-api)

cast-api `ds/fix` (`rlunpvnv`) serves every stored midnight as noon UTC:
`2025-10-03T12:00:00Z`. That keeps the date in every zone from UTC-12 to UTC+11.
Filters compare bounds against the served time and rewrite them onto the raw
column, so no database or pipeline change is needed. Details are in cast-api's
`docs/time-filters.md`, under "Noon serving".

This supersedes `ds/filter2` (reject sub-day bounds for day-precision sources),
which never merged.

The rule works by value, so non-midnight stamps pass through unchanged as UTC
instants. That covers the pre-switch rows of sleepcycle, va_respiratory, and
fluview, and all claims rows.

### 2. Done in the DAGs: switch the deviating pipelines to the release date

On `ds/queue-ts`:

- **fluview:** the key folder, which is the pull date for live pulls. Same-day
  pulls collapse, and the later one overwrites through `update_exact_match`.
  Before replaying, check that no archive zip and pseudo-raw zip share a date, or
  one silently overwrites the other.
- **sleepcycle:** the key folder (the pull date). The source only revises the
  last day or two and is pulled daily, so nothing is lost.
- **va_respiratory:** the date of the upload stamp, since the folder is the
  reference date. `stage_window` still gets the full upload time as `as_of`, so
  it reads exactly the uploads it read before.

Not done: claims, which would take the UTC date of the delivery stamp, at
midnight.

Old rows keep their stamps. Consequences:

- **Forward runs are fine.** The first run after the switch has a later release
  date than anything stored.
- **Patches and replays of dates before the switch don't collide.** A replay of
  sleepcycle 2026-09-20 gets `2026-09-20 00:00`, which doesn't match the stored
  `2026-09-20 14:00` rows. It splits the interval instead of overwriting, and
  takes the out-of-order path because it's earlier than the stored run
  (`versioning.py` only logs a warning for this).
- **A second same-day run on switch day** hits the same case. Deploy when the
  pipeline has no pending run for the current release date.
- **Drain `run_queue` before deploying.** Rows enqueued by the old code hold the
  release date; the new consumer compares them against pull stamps.

### 3. Done in the DAGs: fill `report_ts_actual` from the key

`versioning_ingest_task` calls `queue_ts_from_key(raw_file_name)` instead of
`pendulum.now()`. Claims' `source_timestamp_key` parses too. Pipelines that
merge several files into one run (va_respiratory) must pass a `raw_file_name`
whose stamp is the one we want.

The only reader is the `next_pipeline` tie-break, which can't change the
result, and the `pipeline_runs` index on it isn't unique, so replays sharing a
stamp are fine. Old rows keep ingest time.

Not planned: a migration to fix old rows. Nothing user-facing reads the column.
If we ever do it: recompute `pipeline_runs.report_ts_actual` from
`raw_file_name`, then update versioned and audit rows through `pipeline_run_id`.
The versioned tables are large (claims is billions of rows), so this wants the
batched approach of the migration 0009 driver.

For live runs, pull time and ingest time differ by minutes to hours. The ideal
value is when the run finished and the data became queryable (a `finished_at`),
which would mean writing the stamp after the run commits. The pull stamp is a
close lower bound.

### 4. Deferred: decide the stored representation

Step 1 moves midnight to noon at serving time. We could store noon instead, or
migrate the `report_ts_nominal*` columns to `DATE` so the version key can't hold a
time of day. This only matters if we migrate, so it waits with the migrations.
If we do, pick one first, so each pipeline changes its stamp once and the big
tables get rewritten once. After that, cast-api can serve `report_time` as a
date and expose `report_ts_actual` as acquisition time.

### Small fixes

Done on `ds/queue-ts`:

- Keys are stamped with `pendulum.now(tz="UTC")` in `make_asset_result`, which
  nickel's asset now uses too. Nickel's manual runs with a `source_date` param used to
  stamp that date's midnight; they now stamp the real pull time.
- `run_queue` orders by the key's pull stamp. That also removes its dependence
  on the Postgres session time zone. quartz's enqueue/versioning mismatch
  (enqueue with `delphi_ts`, version with `source_date`) no longer matters,
  since neither value orders the queue.
- NSSP's legacy `T090000` stamps are read as US Eastern (see
  [Other findings](#other-findings-from-the-audit)). The bucket keeps its
  original keys, so `raw_file_name` still names the real object.
- `ensure_dag_params`, which every asset except fluview's pull asset calls
  before emitting, turns datetimes into ISO strings: aware ones in UTC with a
  `Z` suffix, naive ones unchanged. `Metadata.extra` must be JSON, and assets
  put pendulum datetimes in it (every S3 pipeline's `S3FileMetadata.delphi_ts`,
  claims' `date`/`report_date`). The strings match what Airflow's msgpack
  encoder produced before (checked in-container for Chicago, UTC and naive
  values), so pipelines receive the same values. Claims' UTC `report_ts_nominal`
  no longer depends on Airflow internals. Fluview's pull asset emits only S3
  keys.

### Not started

- **Parse claims' `report_date` as a string.** `normalize_claims` and
  `shrink_melted_table` (`claims_tasks.py`) call `report_date.format("YYYY-MM-DD")`,
  but `report_date` arrives as a string, so `str.format` returns the full
  `2020-11-25T20:51:00Z` unchanged. The SQL still works because Postgres casts
  it to the date `2020-11-25`. A plain date parse would make that explicit.

## Options considered

What should `report_ts_nominal` mean? Decided 2026-09-23: the release date.

**Release date (chosen).** Day resolution. Patches overwrite their release in
place, and same-day re-pulls collapse into one version. As-of queries rewrite
history for patches, as legacy did.

**Acquisition time.** Use the filename stamp everywhere. A pull could only open
intervals at its own pull time, so it would never change what an earlier interval
says: a patch to D pulled on D+3 splits at D+3, and "as of D+1" returns the
pre-patch value. Rejected because the stamp is our pull time, not the source's
publish time, and some legacy stamps are made up or Eastern. Keying intervals on
it would claim a precision that doesn't measure what users care about, and would
cost a stamp audit first.

**Both.** The chosen design is the release date for `report_ts_nominal` plus
acquisition time in `report_ts_actual`. The column already exists on every row,
so acquisition time costs only a change to how it's filled. It doesn't give
interval boundaries: a patch to D still overwrites D's rows in place, but the
row's `report_ts_actual` then reads D+3, which makes the rewrite visible.
