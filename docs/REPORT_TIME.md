# Report time

Audit from 2026-09-23, NSSP as the testbed. cast-api started serving
`report_time` as a UTC datetime on 2026-09-22. For most sources that value is a
date with a fake midnight attached. This doc records what we found and the
design question it opened. The plan forward isn't settled.

## Three times, one column

An S3 key like `nssp/20260819/socrata_20260819T161352.csv.gz` carries two times,
and the database adds a third:

| Time | Where | Meaning |
|---|---|---|
| Release date | Key folder (`20260819`), `source_date` | Which release the file is. A patch is a file whose folder names an old release |
| Acquisition time | Filename stamp (`T161352`), `delphi_ts` | When Delphi pulled the file, UTC |
| Ingest time | `report_ts_actual` | When the pipeline ran. For a backfill, that's the backfill's runtime |

The versioned tables key their SCD2 intervals on `report_ts_nominal`. Most
pipelines set it to the release date at midnight. Acquisition time survives only
inside `raw_file_name`.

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

## Open question: what should `report_ts_nominal` mean?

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
its own column, filled from the stamp. Today `report_ts_actual` holds the ingest
time, which is useless after a backfill, so this could repurpose it. cast-api
could then expose issue and acquisition time separately. This is the most
expressive option and the most work.

Whichever way this goes, the value has to come from the S3 key through shared
code in both the asset and pipeline DAGs. That's the only way backfills
reproduce regular runs. Choosing acquisition time or both also means auditing
legacy stamps first, since some are Eastern or made up.

## No-regret fixes

- `make_asset_result`: `pendulum.now(tz="UTC")`.
- Pass `run_queue` the same string the pipeline passes to versioning, instead of
  a zone-aware pendulum value.
- Fix the quartz queue/versioning mismatch.

## Other open questions

- What is the Postgres session `TimeZone` in prod? `run_queue` depends on it
  until the fix above lands.
- Should cast-api's `snapshot_date` get the same guard as `report_time_query`?
  It has the same lookahead for day-precision sources.
