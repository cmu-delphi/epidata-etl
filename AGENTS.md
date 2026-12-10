# epidata-etl
in general, for running python in this project use `uv run` rather than the system python

## Layout

- DAGs live in `dags/`. Shared operators, task groups, and utilities live in `dags/common/`; check there before writing new abstractions.
- `dags/delphi_nhsn/nhsn_asset.py` and `dags/delphi_nhsn/nhsn_pipeline.py` are the canonical reference implementations.
- SQL lives in `include/sql/`, and every SQL file uses Jinja templating.
- `include/sql/common/versioning/` holds the SCD2-style versioning system used across pipelines.
- Tests live in `tests/` and use pytest.

## State and local sources (STLT)

- `dags/delphi_stlt_dashboards/` holds the state and local health department pipelines, one folder per source under `projects/<state>/<source>/`. To add or change one, follow the `stlt-source` skill (`.claude/skills/stlt-source/`).
- This work lives on the long-running branch `aj/stlt-local`, not `dev`.
- These pipelines write Parquet and a DuckLake, not the versioned Postgres tables; `tools/etl.py regression` does not cover them. Run them locally with `uv run tools/stlt_local.py`. On this branch they also run on a schedule from a laptop (`tools/stlt_scheduled.py`, launchd): read [docs/STLT_LOCAL_SCHEDULE.md](docs/STLT_LOCAL_SCHEDULE.md) before changing when or how often a source is pulled.
- **Three rules for every pipeline** (details in [docs/STLT_LOCAL_SCHEDULE.md](docs/STLT_LOCAL_SCHEDULE.md)):
  1. It has a schedule: `schedule = "change_check"` or `"daily"` on the `Pipeline`.
  2. Its cost to the other side is measured (requests and bytes per pull, and who serves them) and recorded in that document's "Every source" table. A source with no cheap change check is pulled at most once a day.
  3. It registers in Canary: `uv run tools/stlt_registration.py` passes, and Canary's tests pass with the indicator list it writes.
- The scheduled job runs from its own clone, `~/stlt-local/epidata-etl`: a change reaches it only once pushed and pulled there. Each run also checks pulls for shrinking, backs the lake up to `cmu-delphi/stlt-lake-backup`, and notifies on failure.
- `dags/delphi_stlt_dashboards/.gitignore` ignores everything in `scripts/` except files it lists by name. A new script there is silently left out of a commit: add a `!/scripts/<name>.py` line for it, and check `git status` shows the file.
- The plan for moving off the laptop is [docs/STLT_SERVER_PLAN.md](docs/STLT_SERVER_PLAN.md).
- Call what they publish **indicators** in prose. Code and API fields keep their names (`measure`, `signal`).

## Testing

- Focus unit-tests on tricky SQL transformations and tricky Python logic.
- Test the behaviour of external services (Airflow REST, S3) against the real service in integration tests, never with fakes. A fake encodes our assumptions about the API, and wrong assumptions are where our bugs come from.
- When a refactor breaks a mock-heavy test of glue code, delete the test rather than port it. Don't suggest restoring such tests.

## Historical code

- `tools/raw_fixes/` scripts and the migrations in `include/sql/migrations/` that are already on `dev` have already run. They are kept as a record of what was done. Review them only for whether they match what was run. Don't suggest hardening, refactors or follow-up steps.

## Airflow setup

This project uses [Astronomer](https://www.astronomer.io/) to manage Airflow deployments.
Local dev is run via `astro dev start`, which generates `compose.yaml` automatically — don't hand-edit it for anything structural.

### Environments

Three environments: local, development (`dev` branch), production (`main` branch).
Environment-specific Airflow config (colours, secrets, etc.) is set in the **Astronomer UI** (Deployment → Environment Variables) — not in code, since it's static per-deployment config.

### Local stack

- See `Justfile` for commands to start and stop the services, and `docker-compose.override.yml` for their configuration.
- Airflow task logs are at `/usr/local/airflow/logs/` inside the containers.
- To run commands inside the Airflow containers, find the container with `docker ps` and call `docker exec` directly.
  Astro appends a hash to container names, so filter by the Compose service label:
  `docker ps -qf "label=com.docker.compose.service=dag-processor" -f name=delphi-etl`
  (or `just _cid <service>`, which wraps exactly that).
  - Only `dags/` is mounted into the container, at `/usr/local/airflow/dags`. A scratch file must live under
    `dags/` (e.g. `dags/_parse_check.py`); files at the repo root aren't visible in-container. Delete it afterwards.
  - The in-container interpreter is `/usr/local/bin/python` (Python 3.14).
  - Use `bash -c`, never `bash -lc`: `-l` sources a host profile, so the command runs with the host PATH/cwd.
  - To check that a DAG parses, write `dags/_parse_check.py` that builds a
    `DagBag("/usr/local/airflow/dags/.../x_pipeline.py")` and inspects `db.import_errors`, then run
    `docker exec "$(just _cid dag-processor)" /usr/local/bin/python /usr/local/airflow/dags/_parse_check.py`.

### Key config files

- `compose.yaml` — generated by astro CLI; holds `x-common-env-vars` applied to all local services
- `.env/.dev.env` — local-only env vars (S3/MinIO creds, `RUNTIME_ENVIRONMENT=local`, etc.)
- `airflow_settings.yaml` — local-only connections, pools, and variables (not deployed)
- `airflow_settings.yaml` connections use placeholder values (`REPLACE_THIS_FILLER_TEXT`) that must be filled locally

### Deployment

Deployments are triggered by GitHub Actions (`.github/workflows/deploy-*.yml`) via `astronomer/deploy-action`.
Environment-specific Airflow config (e.g. colours, secrets) lives in the Astronomer UI, not in the deploy workflows.
The workflows do re-create the `postgres_pool` on each deploy since pool config isn't managed in Astronomer UI.

### Databases

There are two separate Postgres instances locally:
- `postgres` (port 5432) — Airflow's own metadata DB
- `data-postgres` (port 5433) — the ETL data DB (matches Amazon RDS version); pytest connects here too

### Inspecting the data lake and databases

Use `uv run tools/etl.py` for S3 and Postgres access across environments (`--profile local|dev|prod`).
It handles credentials and clears the local minio `AWS_*` env vars for dev/prod, so do not call `aws` directly.
Common commands: `pg sql`, `pg info`, `s3 ls`, `s3 cat`, `s3 get`, `s3 sync`. Run `--help` on any group.
See `tools/README.md` for more.

### Regression testing

`uv run tools/etl.py regression ...` runs pipelines end to end on the local stack, snapshots the versioned
tables and diffs them; `just regression-test <revision>` compares a revision against `dev@origin`.
Run `etl regression` from the repo root.

## Formatting
### SQL in Python
- use jinja templating and avoid f-strings and parameters
- Any SQL longer than 2 lines belongs in it's own file in include.
