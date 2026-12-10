# Running the state and local pipelines on a schedule, locally

How the `delphi_stlt_dashboards` pipelines run on one machine (today a laptop) without Airflow: what a run
does, when runs happen, what each costs the dashboards' hosts, and how to see what happened. This is a
**temporary** setup, until the pipelines run on a server or in Delphi's Airflow deployment
(`docs/STLT_DASHBOARDS_MIGRATION.md`).

## The pieces

| Piece | Where | Role |
|---|---|---|
| Pipelines | `dags/delphi_stlt_dashboards/projects/<state>/<source>/` | One per source. Pull the raw responses over plain HTTP (no browser), archive them, write one canonical Parquet file per run date. |
| Lake | `$STLT_LOCAL_DIR/lake` (default `~/stlt-local/lake`) | A DuckLake: Parquet files, in two tables, `stlt_dash.snapshot` and `stlt_dash.archive` (`dags/common/pipeline/ducklake/README.md`). |
| Catalog | Postgres container `stlt_lake_catalog`, port 5441 | The DuckLake's table catalog. Started by cast-api's `just up-stlt-local`. |
| API | cast-api container, `localhost:8005` | Serves the lake as `stlt_dash_<state>_<source>` sources by running DuckDB over the Parquet files (cast-api `docs/ducklake-backend.md`). |
| Scheduled runner | `tools/stlt_scheduled.py` | One scheduled look at every source. |
| Schedule | launchd job `edu.cmu.delphi.stlt-local`, installed by `tools/stlt_schedule/install.sh` | Starts the runner every three hours. |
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
7. **Appends one line to the run log**, and saves each source's state (`runs/state.json`) after every pull,
   so a killed run loses nothing.

## When sources are pulled

The dashboards are other people's servers. A run asks for as little as it can.

**Tier 1, a cheap change check every run.** Nine sources sit on platforms that publish a "last modified"
time. `Pipeline.change_token` asks for it (`fiftystate/common/change.py`), a few kilobytes, and the source is
pulled only when the token differs from the one seen at its last good pull.

| Sources | Check | Size |
|---|---|---|
| `ca/respiratory_dashboard` | CKAN `resource_show` → `last_modified` | 1 KB |
| `ca/san_francisco_respiratory` | Socrata `/api/views/<id>.json` → `rowsUpdatedAt`, 3 datasets | 22 KB each |
| `tx/bed_occupancy`, `ed_visits_age`, `ed_visits_age_respiratory`, `ed_visits_viral_type`, `hosp_rates`, `resp_deaths` | ArcGIS item `?f=json` → `modified` | 5 KB each |
| `ca/san_bernardino_ili` | ArcGIS layer `?f=json` → `dataLastEditDate`, 3 layers | 8 KB each |

**Tier 2, one pull a day.** The Power BI sources (Los Angeles, Orange, Riverside, Sacramento, Santa Clara,
Dallas, Harris, Tarrant) and Tableau (San Diego) have no cheap check:

- Power BI's `LastRefreshTime` moves when the model refreshes, whether or not the data changed (Orange
  County's refreshed on a day its weekly data had not), and the call that returns it was 4 MB for Orange County.
- A Tableau session's first response is the whole dashboard.

So the only check is a full pull, and they get one a day.

**The daily pull applies to every source**, tier 1 included, in case a token fails to move. A daily period
starts at 20:00 Eastern (`DAILY_HOUR`: 17:00 Pacific, after the working day in both states), not midnight. A
pull is due when the last good one is older than the latest 20:00. A machine that was asleep at 20:00
therefore catches up at its next run, however late.

**Failures** are retried at the next run, at most three times per daily period (`MAX_FAILURES`), then left
until the next.

Adding a change check to a new pipeline: implement `change_token` with a helper from `common/change.py`. A
pipeline without one is tier 2.

## What a run costs the hosts

Measured 2026-12-10. No pipeline touches a health department's own web server: requests go to the hosting
platform (Microsoft, Tableau, Esri, Socrata, California's CHHS portal). Power BI queries run on each
department's Power BI tenant.

| | Requests | Download |
|---|---|---|
| A run that finds nothing due (most runs) | 13, the change checks | about 120 KB |
| A tier 1 pull (when its token changes, and once a day) | 1 to 15 per source, 25 for all nine | 9 MB for all nine |
| The daily tier 2 pull | about 120 | about 20 MB of tables, plus Power BI's setup call per report (4 MB measured for one of 13 reports; the rest not measured) |

A full pull of all 18 sources took 82 seconds. For comparison, one person opening Los Angeles's RESPWatch
page loads the same six Power BI reports and queries every chart on them.

The pipelines send a desktop browser's User-Agent (`common/http.py`, `_HEADERS`), and nothing identifying us.
Whether to send an honest one with a contact address is an open question.

The Airflow DAG (`stlt_dashboards_dag.py`) still runs everything hourly with no tiers. Whoever deploys it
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
- **The checkout:** the job runs `tools/stlt_scheduled.py` from this checkout, on whatever branch is checked
  out when it fires. Switching to a branch without the file makes runs fail, and launchd logs it to
  `~/Library/Logs/StltLocal/scheduled.log`, not to the run log.

So missed runs cost lateness, not data: the worst case is a version whose `report_time` is later than the
source's real change.

## Seeing what happened

- **Epidata Canary, Pipelines page** (`/pipelines`; Canary's `docs/monitors/pipelines.md`): when the scheduler
  last ran, and per source the last look, last pull, last new data, failures and whether data is overdue.
  Canary must run on the same machine.
- **The run log**, `~/stlt-local/runs/runs.jsonl`: per run `started`, `finished`, `trigger`, `error`, and per
  source `action` (`pull`/`skip`), `reason`, `outcome` (`new_data`/`unchanged`/`failed`/`skipped`), `error`,
  `seconds`, `report_time`.
- **Output of scheduled runs:** `~/Library/Logs/StltLocal/scheduled.log`.
- **Expected update days:** a pipeline whose source says which weekday it updates sets `update_weekday`
  (0 = Monday). Three do today: `ca/respiratory_dashboard` and `ca/sacramento_respiratory` (Fridays),
  `ca/riverside_respiratory` (Thursdays). The log carries it, and Canary flags a source as overdue from it.

## By hand

```sh
uv run tools/stlt_scheduled.py --dry-run                      # checks and decisions only; records nothing
uv run tools/stlt_scheduled.py                                # a normal run, logged as "manual"
uv run tools/stlt_scheduled.py --force --source hosp_rates    # pull now, whatever the schedule says
launchctl kickstart gui/$(id -u)/edu.cmu.delphi.stlt-local    # start the scheduled job now
tools/stlt_schedule/install.sh --remove                       # stop scheduling
```

## When this moves

On a server the same runner works under cron or systemd; only `install.sh` is macOS-specific. Under Airflow,
the DAG replaces the launchd job and Airflow's run history replaces the run log, but the tier rules
(`utils/schedule.py`) and the change checks should move into the DAG. A server for the pipelines, cast-api,
the catalog and Canary needs about 2 vCPU, 8 GB of memory and 50 GB of disk (everything stored so far is
under 100 MB); 4 vCPU and 16 GB if it also runs a local Airflow stack.
