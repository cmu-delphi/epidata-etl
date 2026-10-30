# Delphi Epi-Indicator Pipeline

An Extract-Transform-Load (ETL) pipeline for ingesting and transforming
epidemiological data using Airflow and Astronomer.

## Table of Contents

<!-- TOC -->
- [Delphi Epi-Indicator Pipeline](#delphi-epi-indicator-pipeline)
  - [Table of Contents](#table-of-contents)
  - [Quickstart](#quickstart)
  - [Development Setup](#development-setup)
    - [Setup](#setup)
    - [Checking for Outdated Dependencies](#checking-for-outdated-dependencies)
  - [Repo Organization](#repo-organization)
    - [Overview](#overview)
    - [Configuration Files, Settings, and Secrets](#configuration-files-settings-and-secrets)
      - [Private connections without a restart](#private-connections-without-a-restart)
  - [Testing](#testing)
    - [Testing Overview](#testing-overview)
    - [Running Unit Tests](#running-unit-tests)
  - [Expanded Details \& Wiki Reference](#expanded-details--wiki-reference)
<!-- TOC -->

## Quickstart

Onboarding can be a little tricky, but this should get you started with a local
version of our pipelines using Astro.
You will need at a minimum: Docker (or equivalent), Just, and direnv (see
[above](#setup) for installation instructions).

```sh
# Install tool dependencies (Docker, Just, direnv. See below.)

# if you're working on nowcasting
git submodule update --init --recursive

# Initialize the development environment (creates .env/.dev.env which is necessary)
just touch-env

# Start the Astro services
just start-astro-all

# Respawn the Astro services
just respawn-astro-all

# Once services are running, access the Astro web interface at
# <http://localhost:8080/home> with the following credentials:
# - u: admin
# - p: admin

# To stop the Astro services
just stop-astro-all

# To see more Justfile commands
just -l
```

## Development Setup

### Setup

Follow the instructions at the links below to setup your development environment.
Operational CLIs (the `etl` ops CLI, including its `etl local` regression harness, and the
raw-data archive tools) are documented in [`tools/README.md`](tools/README.md).

- Required Tools
  - [**Docker Engine**](https://docs.docker.com/engine/install/) (or another container system that supports
 `docker compose` version 2.20+).
  - [**Astronomer CLI**](https://www.astronomer.io/docs/astro/cli/install-cli/), the recommended method of Airflow
 container management.
  - [**direnv**](https://direnv.net/docs/installation.html), a local environment manager used for development
 environment configuration.
  - [**Just**](https://github.com/casey/just?tab=readme-ov-file#installation), a handy tool for running tasks and
 creating simple start/stop commands for complicated things.
  - [**AWS CLI**](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) for interacting with
 AWS services, like S3. See [documentation](https://awscli.amazonaws.com/v2/documentation/api/latest/index.html).
- Optional Tools
  - Python version and environment management.
    - [**pyenv**](https://github.com/pyenv/pyenv) and
      [**pyenv-virtualenv**](https://github.com/pyenv/pyenv-virtualenv)
    - [**uv**](https://github.com/astral-sh/uv)

    **Note**: Some `just` tasks assume that you have `uv` installed. If you are going to be testing
    the versioning of pulled files using `just`, you may want to install `uv`.

  - A database GUI for inspecting and debugging the Postgres database.
    - [Dbeaver](https://dbeaver.io/)
    - [VSCode PostgreSQL](https://marketplace.visualstudio.com/items?itemName=ms-ossdata.vscode-pgsql)
  - **Docker Desktop** - for
    [Mac](https://docs.docker.com/desktop/setup/install/mac-install/),
    [Windows](https://docs.docker.com/desktop/setup/install/windows-install/),
    [Linux](https://docs.docker.com/desktop/setup/install/linux/).

You will need a local Python environment for running tests, formatting, etc. We use
[uv](https://docs.astral.sh/uv/getting-started/installation/) (0.13.6 or newer), which also installs the right
Python version.

```sh
# Create .venv and install the exact versions pinned in uv.lock
uv sync --extra dev
# Run the tests
just pytest
```

`uv.lock` is committed and CI installs from it with `uv sync --locked`, which fails if the lockfile is out of
date. When you change dependencies in `requirements.txt` or `pyproject.toml`, update the lockfile and commit it
along with your change:

```sh
uv lock
uv sync --extra dev
```

To upgrade one package to the newest version your constraints allow, run `uv lock --upgrade-package <name>`.
`uv sync` removes packages that aren't in the lockfile, so use `uv run --with <pkg>` or `uvx` for one-off tools
rather than `uv pip install`.

### Checking for Outdated Dependencies

To see which of the packages pinned in `requirements.txt` have newer releases
available, run:

```sh
just outdated
```

This filters `uv pip list --outdated` down to just the pinned packages and
prints links to the Astro Runtime and Airflow release notes, so you can review
the relevant changelogs before bumping versions.

## Repo Organization

### Overview

- Core Components
  - [dags](dags) - Airflow DAGs, which are further divided into delphi_* subdirectories according to their relevant
    pipelines. These are:
    - [delphi_claims](dags/delphi_claims)
    - [delphi_geomap](dags/delphi_geomap)
    - [delphi_nhsn](dags/delphi_nhsn)
    - [delphi_nwss](dags/delphi_nwss)
    - [delphi_pipeline_init](dags/delphi_pipeline_init)
    - [delphi_pophive](dags/delphi_pophive)
    - [delphi_population](dags/delphi_population)
    - [delphi_quartz](dags/delphi_quartz)
  - [include](include) - Airflow includes (e.g. SQL commands, etc.)
  - [tests](tests) - Unit tests
- Deployment/Operation Files
 - **!Proceed with Caution!** (unless you're doing DevOps, you shouldn't need to modify these)
  - [docker-compose.override.yml](docker-compose.override.yml)
  - [common-services.yaml](common-services.yaml)
  - [Dockerfile](Dockerfile) - local Astronomer Dockerfile
  - [minio-init.sh](minio-init.sh) - a script used by our containers to initialize the MinIO bucket (
    see [below](#minio))
  - [Justfile](Justfile) - like a Makefile, but for general purpose commands
Astro Specific Files
  - **!Proceed with Caution!** (unless you're doing DevOps, you shouldn't need to modify these)
  - [.astro](.astro)
  - [Dockerfile](Dockerfile) - Astronomer deployment specifically looks for this Dockerfile
  - [requirements.txt](requirements.txt) - Python dependencies for Astronomer deployment and for local Airflow
    development
  - [packages.txt](packages.txt) - For OS-level packages
  - [airflow_settings.yaml](airflow_settings.yaml) - local Astronomer configs for injecting connections and
    variables (see [here](https://www.astronomer.io/docs/astro/cli/develop-project/))

### Configuration Files, Settings, and Secrets

Much of the configuration is done via environment variables.
Below we list the files used to set these variables (in approximate order of precedence).

- `.envrc` - This file auto-loads environment variables into your shell with
  [direnv](https://direnv.net/) (run `direnv allow` to load the new variables
  after changing `.envrc`). Downstream Docker Compose files will prefer these
  environment variables when configuring the containers. **Do not put your
  secrets in this file.**
- `.env/` - This directory contains `.dev.env` and `.prod.env` files. These are
  `.gitignore`'d and are **used to store secrets**. The multiple `.env` files
  strategy is suggested by Astronomer
  [here](https://www.astronomer.io/docs/astro/manage-env-vars#use-multiple-env-files).
- `airflow_settings.yaml` - local Astronomer configs for injecting connections
  and variables (see
  [here](https://www.astronomer.io/docs/astro/cli/develop-project/)). **Do not
  put your secrets in this file.**
- Airflow Web GUI Admin -> Variables - These allow you to modify the runtime
  variables. These are useful for changing pipeline behavior without bringing
  down Airflow services. The first time you run Airflow, you will need to import
  the contents of `test_variables.json` into the Variables tab. After that, it
  should persist across restarts.

#### Private connections without a restart

Connections in `airflow_settings.yaml` are checked into the repo (so no secrets),
and connections defined via `.env/.dev.env` only take effect on a stack restart.
To add private connections to a running stack, keep them in a git-ignored
`.airflow_connections.local.yaml` and load them live with
`just load-airflow-connections`. This removes the need to keep shuffling secrets
out of `airflow_settings.yaml`.

Recommended workflow:

```sh
# Wire your connections up in the Airflow UI first, then dump them into the
# git-ignored file (one-time; repeat whenever you add or change a connection):
just dump-airflow-connections

# They now reload automatically on `just start-astro-all` / `just respawn-astro-all`,
# or any time without a restart with:
just load-airflow-connections
```

## Testing

### Testing Overview

There are roughly three levels of tests in the repository:
1. Unit tests for custom hooks, operators, helper functions, and transformations. We try to maintain high coverage for all components in `dags/common/`. Some tests are integrated and require active database or MinIO service, skipping automatically if services are offline.
2. DAG import and integrity tests ensure that DAGs parse without errors and run within a reasonable time limit.
3. Integration tests run locally via Astro stack or single process debugging.

For detailed testing guidelines, fixture usage, mock configurations, and test data directory structure, please see the [Testing Wiki Page](https://github.com/cmu-delphi/epidata-etl/wiki/Testing).

### Running Unit Tests

As long as you have the dependencies installed in your local environment, you can run the tests with:

```sh
# Run all unit and integration tests (and generate coverage report)
just pytest
# Same as
pytest tests/common --cov=dags --cov-config=pyproject.toml --cov-report=term-missing

# You can also use astro. This is slower and builds Docker images, but
# will run the tests in a more realistic environment.
astro dev pytest --env .env/.dev.env

# Run DAG import and integrity tests
# which runs .astro/test_dag_integrity_default.py
astro dev parse --env .env/.dev.env
```

## Expanded Details & Wiki Reference

For additional guides, advanced development options, and troubleshooting, refer to the [epidata-etl Wiki](https://github.com/cmu-delphi/epidata-etl/wiki):

* [Learning Airflow and Astronomer](https://github.com/cmu-delphi/epidata-etl/wiki/Learning-Airflow-and-Astronomer) provides concepts and documentation search tricks.
* [Running DAGs Locally](https://github.com/cmu-delphi/epidata-etl/wiki/Running-DAGs-Locally) provides instructions on how to set up and run DAGs locally with test data.
* [Testing](https://github.com/cmu-delphi/epidata-etl/wiki/Testing) shows how to organize test data, fixtures, and mock usage.
* [Troubleshooting](https://github.com/cmu-delphi/epidata-etl/wiki/Troubleshooting) provides general development fixes and container debugging commands.
* [MinIO Local Service](https://github.com/cmu-delphi/epidata-etl/wiki/MinIO-Local-Service) provides instructions for setting up and using the local mock S3 storage service.
* [Pre-commit Hooks](https://github.com/cmu-delphi/epidata-etl/wiki/Precommit-Hooks) shows how to use automatic linting and formatting with ruff.
* [Profiling](https://github.com/cmu-delphi/epidata-etl/wiki/Profiling) shows how to track CPU/Memory (memray) performance.
* [Production Deployment](https://github.com/cmu-delphi/epidata-etl/wiki/Production-Deployment) provides production guidelines.
* [Developing Locally Without Docker](https://github.com/cmu-delphi/epidata-etl/wiki/Developing-Locally-Without-Docker) provides instructions for running Airflow standalone (not recommended).
