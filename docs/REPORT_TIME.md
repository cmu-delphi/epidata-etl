# Report time

Audit from 2026-09-23, NSSP as the testbed. cast-api started serving
`report_time` as a UTC datetime on 2026-09-22. For most sources that value is a
date with a fake midnight attached. This doc records what we found and the
design question it opened, and the decision: `report_time` is a release date
(see [Decision](#decision-report_time-is-a-release-date)).

## Three times, one column

An S3 key like `nssp/20260819/socrata_20260819T161352.csv.gz` carries two times,
and the database adds a third:

| Time | Where | Meaning |
|---|---|---|
| Release date | Key folder (`20260819`), `source_date` | Which release the file is. A patch is a file whose folder names an old release |
| Acquisition time | Filename stamp (`T161352`), `delphi_ts` | When Delphi pulled the file, UTC |
| Ingest time | `report_ts_actual` | When the pipeline ran (`pendulum.now()` in `versioning_ingest_task`). For a backfill, that's the backfill's runtime |

The versioned tables key their SCD2 intervals on `report_ts_nominal`. Most
pipelines set it to the release date at midnight. Acquisition time survives only
inside `raw_file_name`.

`report_ts_actual` is stored in `pipeline_runs`, on every versioned row, and in
the audit table. A row's value is rewritten whenever the row's value is written
(insert, `update_exact_match`, split), so it records the run that produced the
current value. The column is ready to hold acquisition time; only the value
written into it is wrong.

Keying on the release date is deliberate. A patch to release D collides with D's
existing rows (`update_exact_match` in `ingest-enrich.sql`) and overwrites them
instead of splitting the interval. The audit table keeps the old values.

## Findings

- **No stored data is wrong yet.** For release-date pipelines, the filename's
  time of day only breaks ties in backfill's one-file-per-date choice, and
  correcting the NSSP stamps wouldn't change any tie. In the local ledger NSSP has
  no patches: all 163 runs have a stamp date equal to the folder date.
- **cast-api implied precision it doesn't have.** An intraday filter like
  `<=2026-08-19T10:00Z` matched a release pulled at 16:13 UTC. That's lookahead.
- **Legacy stamps are mixed.** NSSP's `T090000` files (2024-04 to 2026-01) have a
  made-up time meant as 9am Eastern. Some other legacy files may carry Eastern
  stamps. Live pulls are UTC.
- **Pipelines disagree.** fluview and sleepcycle set `report_ts_nominal` from the
  filename stamp, and va_respiratory from the upload time in the key. Every other
  pipeline uses the release date. The split comes from how each pipeline was
  written, not from the sources. Within a pipeline, regular runs and backfills
  agree, because both read the key.
- **UTC by accident.** `make_asset_result` calls `pendulum.now()` without a zone,
  so the stamp is UTC only because Astro containers run `TZ=Etc/UTC`.
  `throttle_asset_event` writes a zone-aware value into the naive
  `run_queue.report_ts_nominal`, which is correct only while the Postgres session
  zone is UTC. All `report_ts_*` columns are `TIMESTAMP WITHOUT TIME ZONE`.
- **quartz disagrees with itself.** It enqueues `run_queue` with `delphi_ts` but
  versions with `source_date`, so `wait_for_queue_ordering` doesn't order its
  runs within a day.

## What cast-api does now

Two commits on cast-api `development`:

1. The `report_time_query`, `/archive/`, and `/metadata/report_times/` docs say
   that for the release-date sources (`DAY_PRECISION_SOURCES` in
   `src/config.py`), `report_time` has day precision, the time is `00:00:00Z`,
   and finer precision is planned.
2. For those sources, `report_time_query` rejects timestamp bounds that aren't at
   midnight. Pagination cursors are midnight, so they still work.

## Options considered: what should `report_ts_nominal` mean?

**Release (today's majority).** Day resolution. Patches overwrite their release in
place, and same-day re-pulls collapse into one version. This matches the legacy
epidata "issue." `report_time` in cast-api should then be a date, and fluview,
sleepcycle, and va_respiratory are the outliers. The cost is that as-of queries
rewrite history: a patch to D pulled on D+3 shows up in an "as of D+1" query.

**Acquisition time.** Use the filename stamp everywhere. Backfill still works,
because the stamp is in the key. A pull can only open intervals at its own pull
time, so it never changes what an earlier interval says. A patch to D pulled on
D+3 splits at D+3, and "as of D+1" still returns the pre-patch value. That holds
only as far as the stamps are accurate, and they record our pull time, not the
source's publish time. `update_exact_match` then only fires when the same file is
replayed. There will be more interval splits, but we get few pulls a
day, so that's probably minor. The cost is losing "correct release D" semantics.
The release date survives only in the key.

**Both.** Keep `report_ts_nominal` as the release and store acquisition time in
`report_ts_actual`, filled from the stamp. The column already exists everywhere
it's needed, so this costs a one-line change to how it's filled, a data
migration, and cast-api exposure. cast-api could then expose issue and
acquisition time separately.

Whichever way this goes, the value has to come from the S3 key through shared
code in both the asset and pipeline DAGs. That's the only way backfills
reproduce regular runs. Choosing acquisition time or both also means auditing
legacy stamps first, since some are Eastern or made up.

## Decision: `report_time` is a release date

Decided 2026-09-23. `report_ts_nominal` is the release date at midnight UTC for
every pipeline, and cast-api serves `report_time` as a date. `report_ts_actual`
becomes the acquisition time (the pull stamp in the key), and cast-api exposes
it alongside. In the terms above, this is the "Both" option.

Why:

- **Most pipelines already do this.** Only fluview, sleepcycle, and
  va_respiratory need to change.
- **Finer precision would be false as the version key.** The filename stamp is
  our pull time, not the source's publish time, and some legacy stamps are made up
  or Eastern. Keying intervals on it would cost a stamp audit to get a precision
  that doesn't measure what users care about.
- **Run ordering no longer depends on it.** `run_queue` orders by the pull stamp
  in the S3 key (`dags/common/core/queue_ts.py`), so same-day pulls still ingest
  in order when they share a release date. Version time and ingest order are
  separate jobs, and version time can be coarse.
- **It matches legacy epidata `issue`.** That also covers the cost: a patch to D
  pulled on D+3 shows up in an "as of D+1" query, as it did in legacy. The audit
  table keeps the pre-patch values.
- **Acquisition time is nearly free.** `report_ts_actual` already sits on every
  row. Filling it from the key makes it acquisition time without any schema
  change, and exposing it lets clients that want finer timing have it without
  the version key claiming that precision.

What `report_ts_actual` does not give: it's a per-row stamp of the pull that
wrote the current value, not an interval boundary. A patch to D still overwrites
D's rows in place, so "as of D+1" still shows the patched value. The row's
`report_ts_actual` then reads D+3, which at least makes the rewrite visible, and
the audit table keeps the old value and its stamp. Legacy stamps (made up or
Eastern) carry through as they are.

The release date is the UTC date of the release, matching how live S3 folders
are named. Where a pipeline's folder isn't the release date, take the UTC date
of the key's stamp.

### Plan

1. Land the `run_queue` change (`ds/queue-ts`) first. Without it, same-day pulls
   tie in the queue once they share a release date.
2. Switch the three outliers to the release date:
   - **fluview:** the pull date. Same-day pulls collapse, and the later one
     overwrites through `update_exact_match`. Before replaying, check that no
     archive zip and pseudo-raw zip share a date, or one silently overwrites the
     other.
   - **sleepcycle:** the pull date. The source only revises the last day or two
     and is pulled daily, so nothing is lost.
   - **va_respiratory:** the date of the upload stamp. The key's folder is the
     reference date, so it can't be used. `stage_window` filters uploads by
     `as_of=report_ts_nominal`; at midnight, a timestamp comparison would drop
     same-day uploads, so compare by date.
3. Fill `report_ts_actual` from the key: in `versioning_ingest_task`, replace
   `pendulum.now()` with `queue_ts_from_key(raw_file_name)`. Its only other use
   is as a tie-break in `ingest-setup.sql`'s `next_pipeline` ordering, and the
   `pipeline_runs` index on it isn't unique, so replays with the same stamp are
   fine. Check pipelines that merge several files into one run (va_respiratory)
   pass a `raw_file_name` whose stamp is the one we want.

   For live runs, pull time and ingest time differ by minutes to hours, so
   either would do. Backfills are why this has to come from the key: prod
   history was seeded by backfill, so `now()` stamps every historical row with
   the backfill date. The ideal value is when the run finished and the data
   became queryable (a `finished_at`). That means writing the stamp after the
   run commits, which is more work; the pull stamp is a close lower bound.
4. Migrate stored values: recompute `pipeline_runs.report_ts_actual` from
   `raw_file_name`, then update versioned and audit rows through
   `pipeline_run_id`. The versioned tables are large (claims is billions of
   rows), so this wants the batched approach of the migration 0009 driver.
5. cast-api serves `report_time` as a date and exposes `report_ts_actual` as
   acquisition time. `report_time_query` and `snapshot_date` take dates, which
   replaces the midnight-only guard and the `DAY_PRECISION_SOURCES` list.
   Clients learn the new field.
6. Optionally, migrate `report_ts_nominal`, `report_ts_nominal_start`, and
   `report_ts_nominal_end` from `TIMESTAMP` to `DATE` so the version key can't
   hold a time of day. This touches every versioned table, so it can wait until
   the rest settles.

## No-regret fixes

- `make_asset_result`: `pendulum.now(tz="UTC")`.
- Pass `run_queue` the same string the pipeline passes to versioning, instead of
  a zone-aware pendulum value.
- Fix the quartz queue/versioning mismatch.

## Other open questions

- What is the Postgres session `TimeZone` in prod? `run_queue` depends on it
  until the fix above lands.
