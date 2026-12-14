# Running the state and local pipelines on a schedule, locally

How the `delphi_stlt_dashboards` pipelines run on one machine (today a laptop) without Airflow: what a run
does, when runs happen, what each costs the dashboards' hosts, and how to see what happened. This is a
**temporary** setup, until the pipelines run on a server or in Delphi's Airflow deployment
(`docs/STLT_DASHBOARDS_MIGRATION.md`).

## Rules

1. **Every pipeline gets a schedule.** Each `Pipeline` sets `schedule` to `"change_check"` or `"daily"`, and
   has a row in [Every source](#every-source) below. A pipeline without one is not finished.
2. **Work out what it costs the other side before choosing.** For a new or changed source, count the requests
   one pull makes and the bytes it downloads, note who serves them, and look for a cheap change check. Record
   the result in the source's row. The criteria are in [Choosing a schedule](#choosing-a-schedule).
3. **Every pipeline must register in Canary.** After its first scheduled run a source must be in the local
   API's metadata, in Canary's Catalog with every indicator tagged, and on Canary's Pipelines page.
   `uv run tools/stlt_registration.py` checks all of it ([Registering in Canary](#registering-in-canary)).

`tests/delphi_stlt_dashboards/test_schedule_rules.py` enforces rule 1 and the row of rule 2.

## The pieces

| Piece | Where | Role |
|---|---|---|
| Pipelines | `dags/delphi_stlt_dashboards/projects/<state>/<source>/` | One per source. Pull the raw responses over plain HTTP (no browser), archive them, write one canonical Parquet file per run date. |
| Lake | `$STLT_LOCAL_DIR/lake` (default `~/stlt-local/lake`) | A DuckLake: Parquet files, in two tables, `stlt_dash.snapshot` and `stlt_dash.archive` (`dags/common/pipeline/ducklake/README.md`). |
| Catalog | Postgres container `stlt_lake_catalog`, port 5441 | The DuckLake's table catalog. Started by cast-api's `just up-stlt-local`. |
| API | cast-api container, `localhost:8005` | Serves the lake as `stlt_dash_<state>_<source>` sources by running DuckDB over the Parquet files (cast-api `docs/ducklake-backend.md`). |
| Scheduled runner | `tools/stlt_scheduled.py` | One scheduled look at every source. |
| Schedule | launchd job `edu.cmu.delphi.stlt-local`, installed by `tools/stlt_schedule/install.sh` | Starts the runner every three hours. |
| The schedule's checkout | `~/stlt-local/epidata-etl`, a clone on `aj/stlt-local` | What the job runs. Separate from any working checkout, so switching branches while developing can't break a scheduled run. |
| Backup | `$STLT_LOCAL_DIR/backup`, a clone of the private repo `cmu-delphi/stlt-lake-backup` | The lake, a dump of its catalog, the raw archive and the run log (`tools/stlt_backup.py`). |
| Run log | `$STLT_LOCAL_DIR/runs/runs.jsonl` | One line per run. Epidata Canary's Pipelines page reads it. |

`tools/stlt_local.py` still runs everything once, by hand, with no schedule logic and no log.

## What a scheduled run does

`tools/stlt_scheduled.py`, in order:

1. **Takes a lock** (`runs/lock`). If another run holds it, this one logs that and exits.
2. **Checks the catalog is reachable.** If not (Docker isn't running), it logs the error and pulls nothing: a
   pull that can't be loaded would only cost the host a download.
3. **Asks every pipeline for its change token** (`scripts/change_tokens.py`, see below).
4. **Decides, per source, whether to pull** (`dags/delphi_stlt_dashboards/utils/schedule.py`, `decide`).
5. **Pulls each due source**, one at a time: `scripts/run_all.py --state … --source …`. The pipeline archives
   the raw responses, skips parsing if the bytes are identical to its last good pull, and writes the
   canonical file.
6. **Loads it** (`lake_load.load_one`). Data identical to the newest stored snapshot adds no version, so a
   version's `report_time` marks a real change.
7. **Compares its size with the previous good pull** ([Shrinking](#shrinking)).
8. **Backs up**, if anything was pulled and a backup clone exists ([Backup](#backup)). The lock is still
   held, so the files and the catalog dump belong together.
9. **Appends one line to the run log.** Each source's state (`runs/state.json`) is saved after every pull,
   so a killed run loses nothing.
10. **Shows a notification** if anything went wrong ([Notifications](#notifications)).

## When sources are pulled

The dashboards are other people's servers. A run asks for as little as it can. A run starts every three
hours; what it does about a source depends on the source's `schedule`.

**`change_check`: a cheap look every run, a pull only on a change.** The pipeline implements
`Pipeline.change_token` with a helper from `fiftystate/common/change.py`: one small request per dataset for
the host's own "last modified" time. The source is pulled when the token differs from the one seen at its
last good pull.

**`daily`: one pull a day.** The source has no cheap check, so the only way to see a change is to pull
everything.

**The daily pull applies to every source**, `change_check` included, in case a token fails to move. A daily
period starts at 20:00 Eastern (`DAILY_HOUR`: 17:00 Pacific, after the working day in both states), not
midnight. A pull is due when the last good one is older than the latest 20:00. A machine that was asleep at
20:00 therefore catches up at its next run, however late.

**Failures** are retried at the next run, at most three times per daily period (`MAX_FAILURES`), then left
until the next.

The rules are in `dags/delphi_stlt_dashboards/utils/schedule.py` (`decide`).

## Choosing a schedule

Measure first: run the pipeline once into a scratch directory, then count the parts it archived under
`raw/<state>/<source>/<date>/` (one request each, plus any setup requests) and their size.

**A source may be `change_check` (looked at every three hours) only if all of these hold:**

- the host publishes a modification time for the data itself, not for a page or a model refresh;
- one small request per dataset returns it: under about 50 KB, with no session and no download of the data;
- the time has been seen to stay put while the data is unchanged. A time that moves on every refresh would
  turn every look into a pull.

**Otherwise it is `daily`.** Never pull a source without a change check more than once a day.

**Stop and ask before scheduling at all** when a single pull:

- makes more than about 50 requests or downloads more than about 25 MB;
- goes to a health department's own web server rather than a hosting platform;
- needs a browser, or a login, or works around a block (the `stlt-source` skill already forbids the last two).

Such a source may need a weekly pull on its update day, or the department's permission.

What we know about the platforms (measured 2026-12-10):

| Platform | Change check | Why |
|---|---|---|
| CKAN (data.chhs.ca.gov) | `resource_show` → `last_modified`, 1 KB | |
| Socrata | `/api/views/<id>.json` → `rowsUpdatedAt`, 22 KB per dataset | |
| ArcGIS Online item (a file) | item `?f=json` → `modified`, 5 KB | |
| ArcGIS feature layer | layer `?f=json` → `dataLastEditDate`, 8 KB per layer | |
| Power BI, public link | none | `LastRefreshTime` moves when the model refreshes, whether or not the data changed (Orange County's refreshed on a day its weekly data had not), and the call that returns it was 4 MB. |
| Tableau Public | none | A session's first response is the whole dashboard. |

## Every source

One pull of each source, counted from the code and the raw archive of 2026-12-10. The San Luis Obispo, Ventura and San Antonio rows were measured on scratch pulls when those pipelines were added the same day. The `ca/cdph_wastewater` row was measured on a scratch pull on 2026-12-14 (7 s); its 48 MB archived per changed pull is above the 25 MB line in [Choosing a schedule](#choosing-a-schedule) and was left for a decision before it is scheduled (its README, "Cost"). "Setup" is Power BI's
three requests per report before any table is read; their size is not in the archive (4 MB measured for one
report).

| Pipeline | Schedule | Served by | Requests per pull | Download per pull | Change check |
|---|---|---|---|---|---|
| `ca/cdph_wastewater` | change_check | CHHS portal (CKAN datastore API) | 9: 7 pages of 50,000 rows, 1 target list, 1 site table (`sites.json`, a few KB, added after the measured pull) | 48 MB as archived (gzip on the wire, about 6.5 MB) | 1 request, 1 KB |
| `ca/los_angeles_respwatch` | daily | Power BI (6 reports) | 30: 18 setup, 12 tables | 0.5 MB plus setup | none |
| `ca/orange_county_respiratory` | daily | Power BI | 7: 3 setup, 4 tables | 0.1 MB plus setup | none |
| `ca/respiratory_dashboard` | change_check | CHHS portal (CKAN) | 1 | 1.5 MB | 1 request, 1 KB |
| `ca/riverside_respiratory` | daily | Power BI | 7: 5 setup, 1 table, 1 measure | 0.1 MB plus setup | none |
| `ca/sacramento_respiratory` | daily | Power BI | 15: 5 setup, 9 tables, 1 measure | 0.9 MB plus setup | none |
| `ca/san_bernardino_ili` | change_check | ArcGIS Online (3 layers) | 14 pages | 5.8 MB | 3 requests, 24 KB |
| `ca/san_diego_respiratory` | daily | Tableau Public (3 workbooks) | 12: 5 sessions, 2 filter changes | 4.0 MB | none |
| `ca/san_francisco_respiratory` | change_check | DataSF (Socrata, 3 datasets) | 3 | 0.1 MB | 3 requests, 66 KB |
| `ca/san_luis_obispo_respiratory` | daily | Power BI (3 reports) | 12: 9 setup, 3 tables | 0.5 MB plus setup | none |
| `ca/santa_clara_respiratory` | daily | Power BI | 12: 3 setup, 9 tables | 6.6 MB plus setup | none |
| `ca/ventura_respiratory` | daily | Power BI | 6: 3 setup, 3 tables | 1.3 MB plus setup | none |
| `tx/bed_occupancy` | change_check | ArcGIS Online (a file) | 1 | 0.1 MB | 1 request, 5 KB |
| `tx/dallas_county_respiratory` | daily | Power BI | 7: 3 setup, 4 tables | 0.2 MB plus setup | none |
| `tx/ed_visits_age` | change_check | ArcGIS Online (a file) | 1 | 0.5 MB | 1 request, 5 KB |
| `tx/ed_visits_age_respiratory` | change_check | ArcGIS Online (a file) | 1 | 0.7 MB | 1 request, 5 KB |
| `tx/ed_visits_viral_type` | change_check | ArcGIS Online (a file) | 1 | 0.2 MB | 1 request, 5 KB |
| `tx/harris_county_respiratory` | daily | Power BI | 15: 3 setup, 12 tables | 0.2 MB plus setup | none |
| `tx/hosp_rates` | change_check | ArcGIS Online (a file) | 1 | 0.04 MB | 1 request, 5 KB |
| `tx/resp_deaths` | change_check | ArcGIS Online (a file) | 1 | 0.1 MB | 1 request, 5 KB |
| `tx/san_antonio_respiratory` | daily | Power BI | 9: 3 setup, 6 tables | 0.1 MB plus setup | none |
| `tx/tarrant_county_respiratory` | daily | Power BI | 6: 3 setup, 3 tables | 1.1 MB plus setup | none |

## What a run costs the hosts

Measured 2026-12-10. No pipeline touches a health department's own web server: requests go to the hosting
platform (Microsoft, Tableau, Esri, Socrata, California's CHHS portal). Power BI queries run on each
department's Power BI tenant.

| | Requests | Download |
|---|---|---|
| A run that finds nothing due (most runs) | 13, the change checks | about 120 KB |
| Pulling the nine `change_check` sources (each when its token changes, and once a day) | 1 to 14 per source, 24 for all nine | 9 MB for all nine |
| The daily pull of the twelve `daily` sources | 138 | 16 MB of tables, plus Power BI's setup calls (4 MB measured for one of 18 reports; the rest not measured) |

A full pull of all 18 sources took 82 seconds. For comparison, one person opening Los Angeles's RESPWatch
page loads the same six Power BI reports and queries every chart on them.

The pipelines send a desktop browser's User-Agent (`common/http.py`, `_HEADERS`), and nothing identifying us.
Whether to send an honest one with a contact address is an open question.

The Airflow DAG (`stlt_dashboards_dag.py`) still runs everything hourly, with none of these rules. Whoever deploys it
should apply these rules there.

## The schedule on a laptop

`tools/stlt_schedule/install.sh` installs a launchd agent that runs at 02:00, 05:00, … 23:00 local time,
under `caffeinate -i` so the Mac doesn't idle-sleep mid-run. `--remove` uninstalls it.

What a laptop does to the schedule:

- **Asleep at a slot:** launchd runs the job once on wake. Several missed slots become one run.
- **Off, or logged out, at a slot:** the slot is skipped. The next run catches up, because pulls are due by
  age, not by slot.
- **Lid closed** without an external display: the Mac sleeps whatever the power settings say. On AC with the
  lid open this Mac never idle-sleeps (`pmset -g custom`: `sleep 0`).
- **Docker not running:** the run logs "the lake's catalog is not reachable" and pulls nothing.
- **The checkout:** the job runs from whichever checkout `install.sh` was run in. Run it from the schedule's
  own clone, `~/stlt-local/epidata-etl`, never from a working checkout. Scheduled runs use what that clone
  has checked out, so **a change takes effect only after it is pushed and pulled there**:
  `git -C ~/stlt-local/epidata-etl pull --ff-only`. Re-run its `tools/stlt_schedule/install.sh` only when
  `install.sh` itself changed. If the script can't start at all, launchd logs it to
  `~/Library/Logs/StltLocal/scheduled.log`, not to the run log.

So missed runs cost lateness, not data: the worst case is a version whose `report_time` is later than the
source's real change.

## Shrinking

A pull can succeed and still be wrong: a dashboard is redesigned, and the pipeline loads half of what it
did without an error. After every good pull the runner counts the rows of each indicator in the canonical
file and compares them with the previous good pull (`dags/delphi_stlt_dashboards/utils/shape.py`, counts
kept in `runs/shape.json`). It sets `shrunk` on the source's log entry when:

- an indicator that had rows before has none now, or
- total rows fell by more than 20% (`ROWS_DROP`). Sources that publish a rolling window lose a week as they
  gain one, far less than that.

Growth and first pulls are never flagged. The comparison is always with the pull before, so one shrunken
pull is flagged once; Canary keeps showing it for a week, or until a later pull is back to size. Nothing is
blocked: the smaller data is loaded as a new version, because it may be right.

## Backup

The version history exists only on this machine, and for sources that publish a rolling window our own
pulls are the only record of older data. So after every run that pulled something, `tools/stlt_backup.py`
mirrors into the clone at `$STLT_LOCAL_DIR/backup`, commits and pushes:

| In the backup | From |
|---|---|
| `lake/` | `$STLT_LOCAL_DIR/lake` |
| `catalog.sql` | `pg_dump` of the catalog container, taken in the same run |
| `DATA_PATH` | the lake's absolute path, which the catalog records |
| `raw/` | `$STLT_LOCAL_DIR/fiftystate/raw` |
| `runs/` | the run log, `state.json`, `shape.json` |

The repository is `cmu-delphi/stlt-lake-backup` (private); its README has the restore steps. A machine with
no clone at `$STLT_LOCAL_DIR/backup` backs nothing up, which is how to opt out. The run log's `backup` field
records each one (`ok`, `error`, `commit`).

**It will outgrow git.** The first backup was 12 MB. The raw archive adds up to about 15 MB on a day when
every source is re-archived, so allow a few GB a year. That is fine for the weeks this setup is meant to
last; a server should back up to S3 instead ([STLT_SERVER_PLAN.md](STLT_SERVER_PLAN.md)).

## Notifications

At the end of a run the runner shows one macOS notification (`osascript`) if the run could not start (the
catalog was unreachable), a pull failed, a pull shrank, or the backup failed. A clean run shows nothing.
`STLT_NOTIFY=0` turns it off. macOS may ask once to allow notifications from Script Editor.

It can't tell you the laptop is off or asleep: for that, Canary's Pipelines page shows "Not looked at" after
six hours, and only something outside this machine could raise an alarm.

## Seeing what happened

- **Epidata Canary, Pipelines page** (`/pipelines`; Canary's `docs/monitors/pipelines.md`): when the scheduler
  last ran, and per source the last look, last pull, last new data, failures and whether data is overdue.
  Canary must run on the same machine.
- **The run log**, `~/stlt-local/runs/runs.jsonl`: per run `started`, `finished`, `trigger`, `error`, and per
  source `action` (`pull`/`skip`), `reason`, `outcome` (`new_data`/`unchanged`/`failed`/`skipped`), `error`,
  `seconds`, `report_time`, `measures`, `rows`, `shrunk`; and per run `backup`.
- **Output of scheduled runs:** `~/Library/Logs/StltLocal/scheduled.log`.
- **Expected update days:** a pipeline whose source says which weekday it updates sets `update_weekday`
  (0 = Monday). Three do today: `ca/respiratory_dashboard` and `ca/sacramento_respiratory` (Fridays),
  `ca/riverside_respiratory` (Thursdays). The log carries it, and Canary flags a source as overdue from it.

## Registering in Canary

A source is registered when all of these are true. `uv run tools/stlt_registration.py` checks each one for
every pipeline and exits non-zero if any fails:

| Check | Means | If it fails |
|---|---|---|
| **Schedule** | The pipeline sets `schedule`. | Set it (rule 1). |
| **Lake** | The run log shows a good pull, so the lake holds a snapshot. | Run `uv run tools/stlt_scheduled.py --force --source <source>`. |
| **API** | The local cast-api lists `stlt_dash_<state>_<source>` with its indicators. | Start it from cast-api (`just up-stlt-local`). |
| **Catalog** | Canary's merged catalog lists the source (its "Local" endpoint). | Check `Epidata:Endpoints` in Canary's settings, and that Canary is running. |
| **Pipelines page** | Canary's `/api/pipelines` has a row for the source. | Canary must run on this machine, on code that has the Pipelines page. |
| **Tags** | Every indicator name follows the naming pattern, so Canary files it under a pathogen and a measure, not "Other". | Rename the measure, or add the new word to Canary's `IndicatorTags.cs`. |

The tags check has two halves. This tool writes every source's indicator names to a fixture in the Canary
checkout (`--write-indicators`, default `../epidata_canary/tests/EpidataCanary.Tests/Fixtures/stlt_indicators.tsv`),
and Canary's test `Every_local_indicator_is_tagged` fails for any name it can't tag. So after adding a
source: run this tool, then Canary's tests, and commit the fixture in Canary.

## By hand

```sh
uv run tools/stlt_scheduled.py --dry-run                      # checks and decisions only; records nothing
uv run tools/stlt_scheduled.py                                # a normal run, logged as "manual"
uv run tools/stlt_scheduled.py --force --source hosp_rates    # pull now, whatever the schedule says
uv run tools/stlt_backup.py                                   # back up now
git -C ~/stlt-local/epidata-etl pull --ff-only                # give the scheduled job the pushed code
launchctl kickstart gui/$(id -u)/edu.cmu.delphi.stlt-local    # start the scheduled job now
tools/stlt_schedule/install.sh --remove                       # stop scheduling
```

## Waiting for evidence

Things we chose not to settle yet, because a few weeks of the run log will settle them better. They are
tracked on the roadmap in Epidata Canary (`docs/roadmap.md`); look again on or after the date.

| # | What | What to look at | Look again |
|---|---|---|---|
| W1 | **Expected update days.** Only 5 of 21 pipelines set `update_weekday`, so "Overdue" works for those alone. | In `runs.jsonl`, the weekday and hour of each source's `new_data` outcomes. Set `update_weekday` where they agree for three weeks running; leave irregular sources unset. | 2026-12-31 |
| W2 | **Los Angeles reports new data on every pull.** It had three versions within 30 minutes on 2026-12-08. If each daily pull makes a version, its "last new data" means nothing and the lake grows a version a day. | Whether `ca/los_angeles_respwatch` is `new_data` on days the dashboard did not change, and which rows differ between two such versions (a timestamp or a float that moves). | 2026-12-17 |
| W3 | **Whether requests should say who we are.** They carry a browser's User-Agent and nothing identifying us. A scheduled poller is a better citizen if a department can find out who is asking; the repo's guide says to send nothing identifying. | A decision, not data. It matters more once a server polls from a fixed address. | When the server is chosen |
| W4 | **The shrink threshold.** 20% of rows is a guess. | Whether `shrunk` fires on ordinary weeks (too tight) in the log. | 2026-12-31 |

## When this moves

The plan for a server is in [STLT_SERVER_PLAN.md](STLT_SERVER_PLAN.md). The runner works unchanged under
systemd or cron; only `install.sh` is macOS-specific. Under Airflow the DAG replaces the launchd job and
Airflow's run history replaces the run log, but the schedule rules (`utils/schedule.py`) and the change
checks must move into the DAG.
