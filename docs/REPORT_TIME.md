# Report time

What `report_ts_nominal` and `report_ts_actual` hold, how each pipeline fills
them, and what cast-api users see. Last updated 2026-09-30.

## Design

Every S3 key carries both times the versioning system needs:

```
nssp/20240418/socrata_20240418T090000.csv.gz
     ^^^^^^^^         ^^^^^^^^^^^^^^^
  report_ts_nominal   report_ts_actual
```

| Column | Meaning | Source |
|---|---|---|
| `report_ts_nominal` | Release date, the SCD2 version key | Key folder (`source_date`), at midnight UTC |
| `report_ts_actual` | Acquisition time, when Delphi pulled the file. Internal audit only | Filename stamp (`delphi_ts`), UTC |

Both come from the key, so a backfill writes exactly what the regular run wrote.

A patch is a file whose folder names an old release. It collides with that
release's rows (`update_exact_match` in `ingest-enrich.sql`) and overwrites them
instead of splitting the interval. The audit table keeps the old values. Same-day
re-pulls collapse into one version the same way. This matches legacy epidata
`issue`. The cost is that a patch to D pulled on D+3 shows up in an "as of D+1"
query. See [Why the release date](#why-the-release-date).

`run_queue` uses neither column. It orders runs by the pull stamp in the key,
read by `queue_ts_from_key` (`dags/common/core/queue_ts.py`), so same-day pulls
ingest in pull order even though they share a release date. The asset side
enqueues under `queue_key` and the pipeline side checks `raw_file_name`. Both
are the same key, so neither side passes a separate timestamp.
`versioning_ingest_task` reads the same stamp into `report_ts_actual`.

## Timestamps in keys

`make_asset_result` stamps keys with `pendulum.now(tz="UTC")`. fluview and
va_respiratory build their own stamps, also from `pendulum.now("UTC")`. Quartz's
lake keys take the stash drop folder's time, read as UTC
(`parse_drop_folder` in `quartz_stash_client.py`), so for quartz the stamp is
the drop time, not our pull time. Claims' `source_timestamp_key` is the Vendor
delivery time in UTC. All `report_ts_*` columns are
`TIMESTAMP WITHOUT TIME ZONE` holding UTC.

Some legacy stamps aren't UTC pull times:

- NSSP's legacy socrata files (70 files, 20240418 to 20260116) carry a made-up
  `T090000` meant as 9am Eastern. `queue_ts_from_key` reads
  `nssp/.../socrata_` stamps of exactly `T090000` dated on or before 20260116 as
  `America/New_York`, so they become 13:00 or 14:00 UTC. Live socrata pulls
  start 20251230, so the two kinds interleave for three weeks. The bucket keeps
  the original keys, so `raw_file_name` still names the real object.
- Four NSSP files from Nov to Dec 2025 (socrata 20251119, 20251201, 20251205;
  github 20251119) are stamped `T000000`, midnight UTC.
- Other pipelines' legacy files may also carry Eastern stamps. Nobody has
  audited them.

Assets pass datetimes to pipelines through the asset event's `extra`, which must
be JSON. `ensure_dag_params` (`helper_functions.py`), which every asset calls
before emitting, turns datetimes into ISO strings. Aware ones become UTC with a
`Z` suffix, and naive ones stay as they are. Fluview's pull asset is the one
emitter that skips it, and it emits only S3 keys.

## What each pipeline writes

### `report_ts_nominal`

| Pipeline | Value | Example |
|---|---|---|
| nhsn, nssp, nwss, nrevss, nndss, rvdss, nickel, pophive, flusurv, nchs_mortality, quartz | Key folder, midnight UTC | `2026-08-19 00:00` |
| sleepcycle, fluview | Key folder, which is the pull date. Midnight UTC | `2026-08-19 00:00` |
| va_respiratory | Date of the upload stamp, midnight UTC. The folder is the reference date, not the release | `2026-08-19 00:00` |
| claims (inpatient_adm, outpatient_ov) | Delivery time from the Vendor filename, in UTC | `2020-11-25 20:51` |

Pipeline notes:

- **fluview.** Same-day pulls collapse, and the later one overwrites the
  earlier. Before replaying, check that no archive zip and pseudo-raw zip share
  a date, or one silently overwrites the other.
- **sleepcycle.** The source only revises the last day or two and we pull
  daily, so collapsing same-day pulls loses nothing.
- **va_respiratory.** `stage_window` gets the full upload time as `as_of`, so a
  run reads only uploads up to its own.
- **claims.** Claims is the one pipeline that doesn't version on a release date.
  It would take the UTC date of the delivery stamp, at midnight. Nobody has
  switched it yet.

Claims' path for `EDI_AGG_INPATIENT_20201125_1451CDT.csv.gz`:

1. `parse_claims_ftp_filename` (`claims_utils.py`) parses it as
   `2020-11-25 14:51` in `America/Chicago`.
2. `add_asset_metadata` (`claims_asset.py`) sets `report_date` to that zoned
   datetime, and `ensure_dag_params` turns it into `"2020-11-25T20:51:00Z"`.
3. `claims_pipeline` passes that string as `report_ts_nominal`.
4. The versioning SQL casts it to `timestamp`, giving `2020-11-25 20:51:00`.

On the dev database, `report_ts_nominal` matches the UTC stamp in
`raw_file_name` for every claims run, in both DST and standard time.

### `report_ts_actual`

Every pipeline stores the key's pull stamp. Claims' `source_timestamp_key`
parses too. A pipeline that merges several files into one run (va_respiratory)
must pass a `raw_file_name` whose stamp is the one we want.

The pull stamp is a lower bound on the ideal value, which is when the run
finished and the data became queryable. Recording that would mean writing the
stamp after the run commits. For live runs the two differ by minutes to hours.

The only reader is the tie-break in `ingest-setup.sql`'s `next_pipeline` CTE
(`ORDER BY report_ts_nominal ASC, report_ts_actual DESC`). That CTE returns only
`report_ts_nominal`, so the tie-break can't change its result. The
`pipeline_runs` index on the column isn't unique, so replays that share a stamp
are fine.

## Deploying

- Make sure no pipeline runs are in flight during the deploy.
- Rerun the backfills for sleepcycle, fluview, va_respiratory and NSSP.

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
  date and expose `report_ts_actual` as acquisition time.

## Why the release date

Decided 2026-09-23.

**Release date (chosen).** Day resolution. Patches overwrite their release in
place, and same-day re-pulls collapse into one version. As-of queries rewrite
history for patches, as legacy did.

**Acquisition time.** Use the filename stamp everywhere. A pull could only open
intervals at its own pull time, so it would never change what an earlier
interval says. A patch to D pulled on D+3 splits at D+3, and "as of D+1" returns
the pre-patch value. We rejected it because the stamp is our pull time, not the
source's publish time, and some legacy stamps are made up or Eastern. Keying
intervals on it would claim precision about something users don't care about,
and would need a stamp audit first.

**Both.** The chosen design pairs the release date in `report_ts_nominal` with
acquisition time in `report_ts_actual`. Every row already has the column, so
filling it with acquisition time costs little. It doesn't give interval
boundaries. A patch to D still overwrites D's rows in place, but the row's
`report_ts_actual` then reads D+3, which makes the rewrite visible.
