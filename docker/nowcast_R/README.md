# Nowcast_R

Docker image for R-based nowcasting, currently using [epinowcast](https://package.epinowcast.org/).
Used by the `nhsn_nowcast` Airflow DAG.

## Contents

See `install_packages.R` for a list of the packages installed beyond tidyverse.

- **epinowcast** + **cmdstanr** + CmdStan — Bayesian nowcasting via Stan
- **RPostgres** — reads from and writes to the ETL data DB
- **tidyverse** — via the `rocker/tidyverse` base image

## Building

To build,  From this directory, just call:

```bash
docker build -t nowcast_r:latest .
```

R packages are installed from [Posit Package Manager](https://packagemanager.posit.co/) pre-built Linux binaries where available.
CmdStan is compiled from source — this is unavoidable and slow on first build, but cached in subsequent builds.

## Updating packages

Regenerate the lockfile using the same base image as the Dockerfile, from the `docker/nowcast_R/` directory:

```bash
docker run --rm -it -v "$(pwd):/app" -w /app rocker/tidyverse:4.5.3 Rscript install_packages.R
```

This writes a fresh `renv.lock`. Commit it, then rebuild the image.

## Runtime environment variables

The container expects the following environment variables at runtime:

| Variable | Description |
|---|---|
| `PGHOST` | Postgres hostname |
| `PGPORT` | Postgres port (default: 5432) |
| `PGDATABASE` | Database name |
| `PGUSER` | Database user |
| `PGPASSWORD` | Database password |
| `REPORT_DATE` | Nowcast as-of date (YYYY-MM-DD) |
| `SIGNAL` | Signal name to nowcast (e.g. `confirmed_admissions_covid_ew`) |
| `NOWCAST_SCHEMA` | Output schema (e.g. `nhsn_nowcast`) |
| `NOWCAST_TABLE` | Output table (e.g. `epinowcast`) |

## Local dev notes

The Airflow DAG (`nhsn_nowcast.py`) spawns this container via the Docker SDK.
The container must be on the same Docker network as `data-postgres`.
Set `NOWCAST_DOCKER_NETWORK` in your `.env` to match the network Astro creates
(find it with `docker network ls` after `astro dev start`).
