# Delphi Epi-Indicator Pipeline

An Extract-Transform-Load (ETL) pipeline for ingesting and transforming
epidemiological data using Airflow and Astronomer.

## Table of Contents

<!-- TOC -->
- [Delphi Epi-Indicator Pipeline](#delphi-epi-indicator-pipeline)
  - [Table of Contents](#table-of-contents)
  - [Learning Airflow and Astronomer](#learning-airflow-and-astronomer)
  - [Development](#development)
    - [Setup](#setup)
    - [Checking for Outdated Dependencies](#checking-for-outdated-dependencies)
  - [Quickstart](#quickstart)
    - [Running DAGs locally](#running-dags-locally)
      - [Getting test data](#getting-test-data)
      - [Asset-based DAGs](#asset-based-dags)
      - [NSSP and NHSN Backfills](#nssp-and-nhsn-backfills)
  - [Repo Organization](#repo-organization)
    - [Overview](#overview)
    - [Configuration Files, Settings, and Secrets](#configuration-files-settings-and-secrets)
      - [Private connections without a restart](#private-connections-without-a-restart)
  - [Testing](#testing)
    - [Testing Overview](#testing-overview)
    - [Running Unit Tests](#running-unit-tests)
      - [Organizing Test Data Files](#organizing-test-data-files)
      - [Notes on Fixtures and Mocks](#notes-on-fixtures-and-mocks)
  - [Troubleshooting](#troubleshooting)
  - [Additional Services](#additional-services)
    - [MinIO](#minio)
    - [Pre-commit hooks](#pre-commit-hooks)
  - [Profiling](#profiling)
    - [Memory Profiling](#memory-profiling)
    - [CPU Profiling](#cpu-profiling)
    - [Other Profiling](#other-profiling)
  - [Production Deployment](#production-deployment)
  - [Other Workflows](#other-workflows)
    - [Developing Locally Without Docker !Not recommended!](#developing-locally-without-docker-not-recommended)
<!-- TOC -->

## Learning Airflow and Astronomer

Here we collect resources for learning Airflow and Astronomer. Note that the
version is pinned in the URLs (we are using Airflow 3.x and Astro 3.x).

- Airflow Concepts
  - We suggest you read through the Airflow fundamental concepts and best
    practices first. Then you can consult the rest of the documentation as
    needed.
  - Tutorials and Best Practices
    - [Airflow Fundamental Concepts Tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/fundamentals.html)
    - [Airflow Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
    - [DAG Writing Best Practices](https://www.astronomer.io/docs/learn/dag-best-practices)
  - Core Concepts and References
    - [Airflow Core Concepts](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/index.html)
    - [Astronomer Learning Materials](https://www.astronomer.io/docs/learn/)
    - [Airflow CLI](https://airflow.apache.org/docs/apache-airflow/stable/cli-and-env-variables-ref.html)
    - [Astronomer CLI](https://www.astronomer.io/docs/astro/cli/develop-project)
  - Testing
    - [Astronomer Instructions On Testing](https://www.astronomer.io/docs/learn/testing-airflow)
    - [Astronomer Further Reading On Testing](https://www.astronomer.io/blog/testing-your-apache-airflow-dags/)
- Searching Documentation
  - Using search engines is not recommended, since they can take you to an
    incorrect version of the documentation. It is preferred to go to the sites
    below and search there.
  - When searching for core Airflow functionality, use the search box here:
    <https://airflow.apache.org/docs/apache-airflow/stable/tutorial/fundamentals.html>
    - make sure the version option matches the version running here
  - When searching for public interfaces to Airflow (core hooks, operators, etc.),
    find the component you want in the link below, follow the link and use the search box there:
    <https://airflow.apache.org/docs/apache-airflow/stable/public-airflow-interface.html>
    - For instance, to find `dbapi` hook, go
      [here](https://airflow.apache.org/docs/apache-airflow/2.11.0/_api/airflow/hooks/dbapi/index.html),
      click through and search in the search box there.
  - When searching for Airflow Providers documentation, find your provider here:
    <https://airflow.apache.org/docs/apache-airflow-providers/packages-ref.html>
    - Note that the providers are versioned separately from Airflow. See
      requirements.txt for the version of the providers.

## Development

### Setup

Follow the instructions at the links below to setup your development environment.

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

You will need a local Python environment for running tests, formatting, etc.

```sh
# With pyenv
# Install Python 3.12
pyenv install 3.12
# Create a virtual environment for the project called airflow-dev
pyenv virtualenv 3.12 airflow-dev
# Set the local Python version to the virtual environment
pyenv local airflow-dev
# Install the project's dependencies
pip install -e ".[dev]"
# Run the tests
just test

# With uv
# Create a virtual environment for the project
uv venv
# Install the project's dependencies
uv pip install -e ".[dev]"
# Run the tests
just test
```

### Checking for Outdated Dependencies

To see which of the packages pinned in `requirements.txt` have newer releases
available, run:

```sh
just outdated
```

This filters `uv pip list --outdated` down to just the pinned packages and
prints links to the Astro Runtime and Airflow release notes, so you can review
the relevant changelogs before bumping versions.

## Quickstart

Onboarding can be a little tricky, but this should get you started with a local
version of our pipelines using Astro.
You will need at a minimum: Docker (or equivalent), Just, and direnv (see
[above](#setup) for installation instructions).

```sh
# Install tool dependencies (Docker, Just, direnv. See above.)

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

### Running DAGs locally

#### Getting test data

The process for adding these into the

1. Put the appropriate files in
   `tests/data/full/geomap/geomapper_crosswalk_{relevant_date}.parquet`, or
   `tests/data/sample/quartz/fakequartzdata.csv`. The quartz data should be included in this repo, and the geomap data
   can be found by following [these instructions](#getting-test-data-1)
2. run `just load-minio-test-data` to get them from your file-system into min-io; alternatively, it will load as part of
   the startup process for min-io
3. run the appropriate DAG to add them to the database (`geomap` or `quartz`)
4. run any DAGs that use geomapping (e.g. NSSP or NHSN)

There are a number of datasets which need to be present in min-io/S3 to run
certain DAGs/Operators. Additionally:

1. Both the `geomap` DAG and the related geo-mapping operators require crosswalk tables, which are not included in this
   repository.
2. Quartz pulls data from an S3 bucket as it's ingestion step, so we need to add it to the bucket for development
   purposes.
3. NSSP backfill and NHSN backfill require two large compressed archived data sets, which are not included in this
   repository.

If you have access to Delphi's shared drive, you can download
[this entire directory](https://drive.google.com/drive/folders/1SMPm0CWDmcKOSm6FL-ZRjWXJbz4cmDr5?usp=drive_link) and
extract its contents into [tests/data/full](tests/data/full).

The data contained in the `nssp` and `nhsn` subdirectories are compressed. Due to the time these files can take to load
into MinIO, it is not recommended to decompress them except specifically to test the backfills of those DAGs. To
decompress the files:

```sh
# In the nssp subdirectory:
mkdir nssp_archive
tar xzf nssp.tar.gz -C nssp_archive/
# In the nhsn subdirectory:
mkdir nhsn_archive
tar xzf nhsn.tar.gz -C nhsn_archive/
```

At this point, you can run `just load-minio-test-data` if you already have astro running. Otherwise, use
`just start-astro-all` and all the parquet and csv files in [tests/data/**](tests/data) will automatically be loaded
into MinIO.

To make sure this worked, you can look at MinIO by logging in at [localhost:9090](https://localhost:9090). Your terminal
should also tell you as files are uploaded to MinIO.

#### Asset-based DAGs

Airflow 3 Assets are used to trigger the ingestion dags associated with these pipelines which may observe
irregular drops from Socrata. These include:

* [delphi_claims](dags/delphi_claims)
* [delphi_nhsn](dags/delphi_nhsn)
* [delphi_nssp](dags/delphi_nssp)
* [delphi_pophive](dags/delphi_pophive)

To run these pipelines, you will have to activate both the asset production and data ingestion pipelines. The asset
ingestion DAG for a given pipeline will be named like <pipeline_id>_<source_type>_asset, where source_type is the
source, and pipeline_id is the name of the DAG that ingests data into Postgres. With both DAGs switched on, you can
manually trigger the asset production DAG in order to start the data ingestion DAG.

#### NSSP and NHSN Backfills

TODO, but really just
see [Dmitry's instructions](https://drive.google.com/file/d/1O5wypoMetKVKtae9f4peLvVs_ie8U7EE/view?usp=sharing)
Warning: To run the full NSSP backfill using the provided data, you will need >200GB of free storage.

## Repo Organization

### Overview

- Core Components
  - [dags](dags) - Airflow DAGs, which are further divided into delphi_* subdirectories according to their relevant
    pipelines. These are:
    - [delphi_claims](dags/delphi_claims)
    - [delphi_geomap](dags/delphi_geomap)
    - [delphi_google_symptoms](dags/delphi_google_symptoms)
    - [delphi_nhsn](dags/delphi_nhsn)
    - [delphi_nwss](dags/delphi_nwss)
    - [delphi_pipeline_init](dags/delphi_pipeline_init)
    - [delphi_pophive](dags/delphi_pophive)
    - [delphi_population](dags/delphi_population)
    - [delphi_quartz_covid](dags/delphi_quartz_covid)
    - [delphi_quartz_flu](dags/delphi_quartz_flu)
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

There are roughly three levels of tests:

- Unit tests for custom hooks, operators, helper functions, and transformations.
    - We try to maintain high coverage for all components in `dags/common/`.
    - Some of our tests are more "integrated", meaning they require external services
      to be running, such as the Postgres database or the MinIO bucket. We have these
      tests configured to automatically skip if the services are not running. These
      tests use the `pg_hook`, `pg_hook_delphi`, and `minio_client` fixtures in
      `tests/conftest.py`.
- DAG import and integrity tests.
    - DAG import tests ensure that DAGs can be imported without errors and that they
      import in a reasonable amount of time. Since Airflow periodically reloads all
      DAGs, they must not do any expensive computations at load time (e.g. no
      network requests or slow service calls). There can also be custom requirements
      that DAGs must abide by, for example: all DAGs must have tags, etc.
    - Import tests are run with `astro dev parse --env .env/.dev.env` which runs
      [test_dag_integrity_default.py](.astro%2Ftest_dag_integrity_default.py).
- Integration tests for the pipeline as a whole.
    - Deploy your code locally with `just start-airflow-all` and check the graph,
      trigger the DAG and check that the DAG runs as expected using the logs.
    - If you want to not run a docker-compose service, you can set up your local
      environment and within every DAG, the last few lines should have
  ```python
  if __name__ == "__main__":
      dag_name().test()
  ```
    - This allows you to run your DAG in a single python process. More information
      in [link](https://airflow.apache.org/docs/apache-airflow/2.6.0/core-concepts/executor/debug.html)

### Running Unit Tests

As long as you have the dependencies installed in your local environment, you
can run the tests with:

```sh
# Run all unit and integration tests (and generate coverage report)
just test
# Same as
pytest tests/common --cov=dags --cov-config=pyproject.toml --cov-report=term-missing

# You can also use astro. This is slower and builds Docker images, but
# will run the tests in a more realistic environment.
astro dev pytest --env .env/.dev.env

# Run DAG import and integrity tests
# which runs .astro/test_dag_integrity_default.py
astro dev parse --env .env/.dev.env
```

#### Organizing Test Data Files

Here are some guidelines on test data file use and storage.

- Prefer `.csv` and `.txt` formats to keep test data readable as diffs
- Small test files committed to the repo will be in `tests/data/sample/`; small
  means ~100 lines
- Large test files won't be committed to the repo will be in `tests/data/full/`; large
  large means larger than ~100 lines or undiffable binary blobs (like Parquet)
- In general, use discretion on test files, try to minify test files to ~100
  lines

#### Notes on Fixtures and Mocks

- See `tests/conftest.py` for common fixtures and mocks.
    - In particular, `mock_airflow_connections` is a useful fixture for mocking
      Airflow connections. If you add a custom hook, make sure to add it to the
      patch list in the `mock_airflow_connections` fixture. This fixture is set to
      autorun for all tests, since it is used in many tests.
    - If you require access to the Minio bucket, you can use the `minio_client` fixture.
    - If you require access to the Postgres database, you can use the `pg_hook` or
      `pg_hook_delphi` fixtures to get a PostgresHook connected to the local
      database.
- Remember to "patch where you use" (see
  [here](https://nedbatchelder.com/blog/201908/why_your_mock_doesnt_work.html)).
- A common gotcha: patching has to match the way you import local files in the
  test file. If you use `import dags...` at the top, the patch has to be `from dags...`;
  if you use `import common...` at the top, the patch has to be `from common...`.

## Troubleshooting

- If you're developing on Windows WSL and you run into permissions issues when
  running Just commands, see [here](https://github.com/casey/just/issues/2702).
  You can use the `just wsl-fix` command to automatically fix this.
- Changing code while Airflow service is deployed may result in unexpected
  behavior. If changing branches, stop/kill the service before changing branch.
- If DAGs are stale and not updating as expected, try restarting the Astro stack
  with `just respawn-astro-all`.
- You can only use either Airflow or Astro at a time. Use these commands to switch
  between Astro and Airflow. These will kill your current setup and prune all
  dangling volumes, then restart the new setup.
  ```sh
  just switch-to-airflow
  just switch-to-astro
  ```
- If you have conflicts with the default Airflow ports, you can change them with
  [astro cli
  config](https://www.astronomer.io/docs/astro/cli/configure-cli/#set-global-configurations),
  for example (this will modify the global config, which is stored in `~/.astro/config.yaml`):

- With airflow 3, there is additional component called api-server which is the
  sole access point for metadata DB for tasks and workers more information
  [here](https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html)

  ```sh
  # For DB (default is 5432):
  astro config set -g postgres.port 5433 # (5432 -> 5433)
  # For webserver (default is 8080):
  astro config set -g webserver.port 8081 # (8080 -> 8081)
  astro config set -g api-server.port 8081
  ```

- Helpful commands for debugging containers:

  ```sh
  # To see the running containers
  docker ps

  # To get into a shell in a running container
  docker exec -it airflow-demo-airflow-1 bash

  # To see the logs of a running container
  docker logs -f airflow-demo-airflow-1

  # To view the environment variables set in a container
  docker exec -it airflow-demo-airflow-1 env

  # To view the Airflow configuration set in a container
  # https://airflow.apache.org/docs/apache-airflow/stable/howto/set-config.html
  docker exec -it airflow-demo-airflow-1 airflow config list

  # To see the resolved Docker Compose configuration
  docker compose -f docker-compose.airflow-dev.yaml config

  # To get into the Postgres container and interact with the database
  docker exec -it airflow-demo-postgres-1 psql -U airflow -W airflow
  # \l - list databases
  # \c airflow - connect to the airflow database (pw: airflow)
  # \dt - list tables
  # \d+ <table_name> - describe a table
  # \dt *. - inspect available schemas
  # SET search_path TO your_schema,public; - add your schema to search_path, to avoid qualified names
  #                                          e.g. your_schema.pull_data_20250530
  #                                          https://www.postgresql.org/docs/current/ddl-schemas.html#DDL-SCHEMAS-PATH
  # \q - quit
  # \? - show help
  ```

## Additional Services

### MinIO

[MinIO](https://github.com/minio/minio) is a mock S3 service for local
development. It is started by default along with Airflow/Astro. The intent is to
make it easier to develop against S3-type resources locally, and to emulate S3
usage in the non-dev context, without needing to create a bunch of real test
buckets (there is, of course, a use case for doing that as well, but hopefully
this simple MinIO setup helps somewhat).

The configuration is in [common-services.yaml](common-services.yaml).
The initialization script is [minio-init.sh](minio-init.sh).

Some useful commands:

```sh
# Access the management console at <http://localhost:9000> with:
# - u: root
# - p: password4321!

# You can also use the `aws` cli to access the bucket, assuming
# you have AWS_ENDPOINT_URL, AWS_ACCESS_KEY_ID, and AWS_SECRET_ACCESS_KEY
# set in your environment appropriately.
#
# Example:
# AWS_ENDPOINT_URL=http://localhost:9000
# AWS_ACCESS_KEY_ID=localdev
# AWS_SECRET_ACCESS_KEY=localdev4321!
#
# Installing the AWS CLI: https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html
# Using the AWS CLI: https://docs.aws.amazon.com/cli/latest/reference/s3/

# List the contents of the bucket
aws s3 ls s3://localdev --recursive
```

You can test that this works by running this DAG
[test_minio_bucket](http://localhost:8080/dags/test_minio_bucket/grid). It curls
our Covidcast API metadata endpoint, stores the result in the localdev bucket,
and then passes the S3 URL to XCom.

### Pre-commit hooks

We use [precommit](https://pre-commit.com/) to run
[ruff](https://github.com/astral-sh/ruff) for linting and formatting before
every commit. If either command fails, the commit will be undone. You can
install these with the following commands:

```sh
# Installing with pip (make sure you're in the venv)
pip install ruff
pip install pre-commit

# Installing with uv
uv tool install ruff
uv tool install pre-commit
# To use ruff
uvx ruff check dags
uvx ruff format dags

# Install pre-commit hooks
pre-commit install

# Example output:
$ git add dags/delphi_nssp/nssp.py
$ git commit -m "test"
ruff check...............................................................Passed
ruff-format..............................................................Failed
- hook id: ruff-format
- files were modified by this hook

1 file reformatted

$ git add dags/delphi_nssp/nssp.py
$ git commit -m "test"
ruff check...............................................................Passed
ruff-format..............................................................Passed
[notifiable_diease a50512e] test
 1 file changed, 1 insertion(+)

# If making quick commits and want to bypass precommit, use:
git commit --no-verify
```

## Profiling

### Memory Profiling

For memory profiling, we use: <https://github.com/m1racoli/airflow-memray>.

To profile specific tasks, modify the environment variable
in [docker-compose.airflow-dev.yaml](docker-compose.airflow-dev.yaml)
`AIRFLOW__MEMRAY__TASKS: ''`. For example:

```sh
# To test all pull tasks
AIRFLOW__MEMRAY__TASKS="*pull_data*"

# To test a specific dag
AIRFLOW__MEMRAY__TASKS="nssp.*"

# To test a specific task within a specific dag
AIRFLOW__MEMRAY__TASKS="nssp.pull_data"
```

Astro will require additional configuration:

```sh
# Add to requirements.txt
airflow-memray==0.1.1

# Add to .env/.dev.env, adjusting TASKS as needed (see examples above)
AIRFLOW__MEMRAY__BASE_FOLDER=s3://localdev/memray
AIRFLOW__MEMRAY__STORAGE_CONN_ID=aws_default
AIRFLOW__MEMRAY__TASKS=*

# Or add to airflow_settings.yaml (untested)
memray:
  base_folder: s3://localdev/memray
  tasks: *
  storage_conn_id: aws_default
```

Check out the Extra Links under the Details tab when your task is done running.

### CPU Profiling

TODO.

### Other Profiling

TODO.

## Production Deployment

TODO.

## Other Workflows

### Developing Locally Without Docker !Not recommended!

**Warning**: Due to limitations and conflicts with Astro, this method is not
recommended, so proceed with caution. See the [Airflow
documentation](https://airflow.apache.org/docs/apache-airflow/stable/start.html)
for comprehensive information.

Many of the [prerequisites](#required) are still required. You will also need to
setup a local Python environment and install the project's dependencies.

```sh
# With pyenv
# Install Python 3.12
pyenv install 3.12
# Create a virtual environment for the project called airflow-dev
pyenv virtualenv 3.12 airflow-dev
# Set the local Python version to the virtual environment
pyenv local airflow-dev
# Install the project's dependencies
pip install -e ".[dev]"

# Run Airflow standalone
airflow standalone
```

This will create a home directory which the default `~/airflow` which will create `airflow.cfg`
which expect the dag files to be under the home directory

Limitations:

- with airflow standalone it can only run using `sequential executor` and sqlite (no / limited parallelism)
    - may not be able to run dags (bottlenecks)
- need to set additional external services
- potential conflicts with astro and vanilla docker compose setup.
    - airflow.cfg will conflict with astro setup.
