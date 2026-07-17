# Nowcast_R

Docker image for R-based nowcasting, currently using [epinowcast](https://package.epinowcast.org/).
Used by the `nhsn_nowcast` Airflow DAG.

## Models used
- DelphiRF: see [their paper](https://journals.plos.org/ploscompbiol/article?id=10.1371/journal.pcbi.1013709) for discussion
## Contents

See `install_packages.R` for a list of the packages installed beyond tidyverse.

- **epinowcast** + **cmdstanr** + CmdStan — Bayesian nowcasting via Stan
- **RPostgres** — reads from and writes to the ETL data DB
- **tidyverse** — via the `rocker/tidyverse` base image

## Building

The R model package (`delphi-api-nowcasters/`) is a **git submodule** pointing at
[`cmu-delphi/delphi-api-nowcasters`](https://github.com/cmu-delphi/delphi-api-nowcasters).
The Dockerfile `COPY`s it in, so initialize it first (from the repo root), or the build fails on an empty directory:

```bash
git submodule update --init nowcast/delphi-api-nowcasters
```

To build, from this directory call:

```bash
docker build -t nowcast_r:latest .
```

R packages are installed from [Posit Package Manager](https://packagemanager.posit.co/) pre-built Linux binaries where available.
CmdStan is compiled from source — this is unavoidable and slow on first build, but cached in subsequent builds.

## Updating packages

Regenerate the lockfile using the same base image as the Dockerfile, from the `nowcast/` directory:

```bash
docker run --rm -it -v "$(pwd):/app" -w /app rocker/tidyverse:4.5.3 Rscript install_packages.R
```

This writes a fresh `renv.lock`. Commit it, then rebuild the image.

## Runtime interface

The container's entrypoint is `run_nowcast.R`, invoked with CLI flags (see
`run_nowcast_container()` in `dags/common/pipeline/utils/nowcast_container.py`):

```
Rscript /app/run_nowcast.R --model <model> --signal <signal> --report-date <date> --pipeline <pipeline> [model-specific args...]
```

Run `Rscript run_nowcast.R --help` for the full flag list, including model-specific options for
`epinowcast` (`--chains`, `--iter-warmup`, `--iter-sampling`) and `delphirf` (`--ref-lag`,
`--training-days`, `--lp-solver`).

The DB connection is read from the environment, not CLI flags:

| Variable | Description |
|---|---|
| `PGHOST` | Postgres hostname |
| `PGPORT` | Postgres port (default: 5432) |
| `PGDATABASE` | Database name |
| `PGUSER` | Database user |
| `PGPASSWORD` | Database password |

`NOWCAST_FAST_MODE=1` overrides chain/iteration counts to minimal values, for smoke-testing.

## Local dev notes

The Airflow scheduler spawns this container via the Docker SDK, talking to a dedicated
Docker-in-Docker sidecar (`nowcast-docker` in `common-services.yaml`) over
`DOCKER_HOST=tcp://nowcast-docker:2375` rather than the host's own Docker socket — this keeps the
setup portable across team members running rootful or rootless Docker. The sidecar has its own
empty image store, so images must be pushed to the local registry rather than relying on the
host's image cache:

```bash
just build-nowcast-image
```

See `docs/NOWCAST_GUIDE.md` for the full pipeline architecture (DAG flow, model artifact
registry, prediction table layout).


## TODOs
- [x] viable testing framework: the `{pipeline}_nowcast_evaluation` DAG (see `dags/common/pipeline/nowcast_evaluation_dag.py`) runs any missing (config, report date) pairs for a date range (prefiltered against the `model_artifacts` registry, with `run_nowcast.R --skip-existing` as the backstop), scores them (WIS, absolute error of the median) into per-artifact `{pipeline}_nowcasts.<prediction_table>_scores` tables, and renders a marimo evaluation notebook to S3
- [ ] Add model caching in some way; otoh, for nhsn it took literally 20s to run for 52 states. On county data (~3300 geos) that's ~21 minutes. Might be worth it for claims.
