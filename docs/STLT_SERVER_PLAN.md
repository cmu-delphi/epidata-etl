# State and local pipelines: rough plan for a server

Status: a plan, written 2026-12-10. Nothing here is built. Today everything runs on one laptop
([STLT_LOCAL_SCHEDULE.md](STLT_LOCAL_SCHEDULE.md)). This says what a server needs to take that over, in
the order to do it, and what is still undecided.

## What moves

| Piece | Today | On the server |
|---|---|---|
| Scheduler | launchd, every 3 hours | a systemd timer, same slots (step 1); later Airflow (step 3) |
| Runner | `tools/stlt_scheduled.py` from a working checkout | the same script, from a checkout pinned to a commit |
| Lake data | `~/stlt-local/lake` (Parquet) | a directory on the server's disk; later S3 |
| Raw archive | `~/stlt-local/fiftystate/raw` | the same, beside the lake |
| Lake catalog | Postgres container `stlt_lake_catalog` | the same container, with a nightly dump |
| API | cast-api container, port 8005 | the same, behind the server's reverse proxy |
| Canary | a dev server on the laptop | the published container, pointed at the server's API |
| Backup | git, to `cmu-delphi/stlt-lake-backup`, after each run that pulls | S3, nightly (git will not hold a year of the raw archive) |
| Failure notice | a macOS notification | email or chat from the server, and a check from outside it |
| Run log | `~/stlt-local/runs/runs.jsonl`, read by Canary's Pipelines page | the same file, mounted read-only into Canary |

## Size

Measured on the laptop: one full run of all 18 sources takes about 80 seconds on one core and peaks under
1 GB. The lake and the raw archive are about 50 MB each after three days.

- **Enough for now:** 2 vCPU, 8 GB of memory, 50 GB of disk. That covers the runner, the catalog, cast-api
  and Canary.
- **With a local Airflow** (scheduler, webserver, its own Postgres): 4 vCPU, 16 GB.
- **Growth:** storage grows with new versions, not with runs. A guess of 100 sources, each a few MB per
  changed pull, is still under 50 GB a year. Check the real rate after a month before buying more.
- Any Linux with Docker. It needs outbound HTTPS only; nothing has to reach it from outside except whoever
  reads the API and Canary.

## Steps

**1. Lift and shift (about a day).** The runner is not macOS-specific; only `tools/stlt_schedule/install.sh`
is.

1. Install Docker and `uv`; clone epidata-etl and cast-api.
2. Start the catalog and cast-api with cast-api's `just up-stlt-local`, with `STLT_LOCAL_DIR` set to the
   server's data directory.
3. Either copy the laptop's history, or start empty. To copy: stop the laptop's job, then restore from the
   backup repository (`cmu-delphi/stlt-lake-backup`; its README has the steps) at **the same absolute path**. DuckLake records
   the data path in the catalog and refuses another, so the path must match or the catalog must be
   re-pointed. Starting empty loses three days of versions and is simpler.
4. Add a systemd service and timer for `uv run tools/stlt_scheduled.py` at the same eight slots, with
   `Persistent=true` so a slot missed during a reboot runs at start-up. Set `STLT_SCHEDULED=1` so runs are
   logged as scheduled. This unit file still has to be written; it replaces `install.sh`.
5. Run Canary with `Pipelines:RunLog` pointing at the run log and its "Local" endpoint at the server's
   cast-api.
6. Run `uv run tools/stlt_registration.py --canary <the server's Canary>`: all checks must pass.
7. Remove the laptop's job (`tools/stlt_schedule/install.sh --remove`). Two schedulers must never run at
   once: each would poll the dashboards, doubling what we ask of them.

**2. Make it safe to leave alone.**

- A nightly `pg_dump` of the catalog and a copy of `lake/` and `raw/` off the machine. The catalog and the
  Parquet files are only useful together, so back them up together.
- An alert when the scheduler stops. Canary's Pipelines page already shows "Not looked at" after six hours;
  someone has to be told. A cron check of the last line of the run log is enough.
- Log rotation for the runner's output. The run log itself grows about 6 KB a run (18 MB a year) and can
  stay.

**3. Airflow, if this stays ours.** The DAG `stlt_dashboards_dag.py` exists but runs every source hourly
with none of the schedule rules. Before it is switched on anywhere:

- move `decide` (`utils/schedule.py`) and the change checks into the DAG, one task per source, so the cost
  to the hosts is the same as today;
- keep per-source state (last good pull, last token) in Airflow Variables or a small table, in place of
  `state.json`;
- write the same run record somewhere Canary can read, or retire the Pipelines page for Airflow's own
  history;
- move the lake to S3 and the catalog to the shared Postgres, as
  [STLT_DASHBOARDS_MIGRATION.md](STLT_DASHBOARDS_MIGRATION.md) plans.

## Undecided

- **Who owns it.** If this moves to Dmitry's team, step 3 is theirs and steps 1 and 2 may be skipped. The
  rules in STLT_LOCAL_SCHEDULE.md (a schedule for every pipeline, the cost to the other side, registration
  in Canary) should move with it.
- **Where.** A CMU machine or a cloud instance. A cloud instance makes all our requests come from one cloud
  address, which some hosts block more readily than a university's.
- **Whether to say who we are.** Requests carry a generic User-Agent today. A server polling on a fixed
  schedule is a better citizen if a department can find out who is asking. Not changed; needs a decision.
- **Access to the API and Canary:** open, campus-only, or behind the existing gateway.
- **Whether the three days of laptop history are worth carrying over.**
