# Nowcast_R

Docker image for R-based nowcasting, currently using [epinowcast](https://package.epinowcast.org/).
Used by the `nhsn_nowcast` Airflow DAG.

## Models used
- DelphiRF: see [their paper](https://journals.plos.org/ploscompbiol/article?id=10.1371/journal.pcbi.1013709) for discussion
## Contents

See `install_packages.R` for the list of installed packages.

- **epinowcast** + **cmdstanr** + CmdStan — Bayesian nowcasting via Stan
- **RPostgres** — reads from and writes to the ETL data DB
- **dplyr**, **tidyr**, **purrr** — data munging; the base image is the minimal `rocker/r-ver`

## Building

The R model package (`delphi-api-nowcasters/`) is a **git submodule** pointing at
[`cmu-delphi/delphi-api-nowcasters`](https://github.com/cmu-delphi/delphi-api-nowcasters).
The Dockerfile `COPY`s it in, so initialize it first (from the repo root), or the build fails on an empty directory:

```bash
git submodule update --init nowcast/delphi-api-nowcasters
```

To build, from the repo root call:

```bash
just build-nowcast-image
```

This tags the image `localhost:5002/nowcast_r:latest` and pushes it to the local registry.
Both the Airflow DinD sidecar and `just run-nowcast` use this image.

R packages are installed from [Posit Package Manager](https://packagemanager.posit.co/) pre-built Linux binaries where available.
CmdStan is compiled from source — this is unavoidable and slow on first build, but cached in subsequent builds.

## Updating packages

Regenerate the lockfile using the same base image as the Dockerfile, from the `nowcast/` directory:

```bash
docker run --rm -v "$PWD:/app" -w /app rocker/r-ver:4.5.3 Rscript install_packages.R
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

After the import, fit, and write stages, the script logs `memory stage=<stage> current_mib=<n> peak_mib=<n> limit_mib=<n>` from the container's cgroup.
`limit_mib` is `unlimited` when the container has no memory limit, as in local Docker.
It also logs `cpu stage=<stage> cores_avg=<n> limit=<n> throttled_pct=<n>` for the time since the previous stage.
`throttled_pct` is the percent of wall time in which the CPU limit stopped the container: if it is high, more CPU makes the stage faster.
The R code is single-threaded, so more than 1 CPU does not help.
Use the peak to size the pod with the `nowcast_pod_resources` Airflow Variable (see the `Nowcasting` wiki page).
If the pod is OOM-killed, the last logged stage shows how far it got.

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
