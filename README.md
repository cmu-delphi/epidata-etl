# Delphi indicator pipeline

A ETL pipeline serving epidemiological data using Airflow.

## Table of Contents
<!-- TOC -->
* [Learning Airflow and Astronomer](#learning-airflow-and-astronomer)
  * [Airflow Concepts](#airflow-concepts)
  * [Optional Readings](#optional-readings)
* [Development Setup](#development-setup)
  * [Required](#required)
  * [Optional](#optional)
  * [Quickstart](#quickstart)
  * [Warning](#warning)
  * [Repo Organization](#repo-organization)
  * [Configuration Files](#configuration-files)
  * [Making Changes to the Code](#making-changes-to-the-code)
  * [Developing with Astronomer](#developing-with-astronomer)
  * [Bug Warning](#bug-warning)
  * [Additional Services](#additional-services)
    * [MinIO](#minio)
    * [Pre-commit hooks](#pre-commit-hooks)
  * [Developing Locally Without Docker](#developing-locally-without-docker)
    * [Limitations](#limitations)
  * [Troubleshooting](#troubleshooting)
* [Testing](#testing)
  * [Unit Tests](#unit-tests)
  * [Dag integrity](#dag-integrity)
  * [Dag structure and dependency](#dag-structure-and-dependency)
  * [Profiling](#profiling)
* [Production Deployment](#production-deployment)
<!-- TOC -->

## Learning Airflow and Astronomer

Read through the airflow tutorial along with source documentation for unfamiliar tools before proceeding.

### Airflow Concepts
Make sure to understand the fundamental concepts of airflow before proceeding:
[Airflow tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/fundamentals.html)

### Optional Readings
- [Airflow concepts](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/index.html)
- [Airflow best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Airflow testing](https://www.astronomer.io/docs/learn/testing-airflow/)
- [Airflow more testing](https://www.astronomer.io/blog/testing-your-apache-airflow-dags/)
- [Astronomer CLI](https://www.astronomer.io/docs/astro/cli/develop-project)
- [Astronomer tutorial](https://www.astronomer.io/docs/learn/)

## Development Setup

### Required

- **Docker Engine** (highly suggested!) or other compatible container system that supports `docker compose` version 2.20+.
  - <https://docs.docker.com/engine/install/>
- **Astronomer CLI** - Recommended method of development
  - <https://www.astronomer.io/docs/astro/cli/install-cli/>
- **direnv** - Local environment management and useful for keeping and sharing basic development configurations.
  - <https://direnv.net/docs/installation.html>
- **Just** - Handy for running tasks and creating simple start/stop commands for complicated things.
  - <https://github.com/casey/just?tab=readme-ov-file#installation>

### Optional

- **pyenv** or **uv** - (highly suggested) or other python version management
  - <https://github.com/pyenv/pyenv>
  - <https://github.com/pyenv/pyenv-virtualenv> (needed for pyenv virtualenv command)
  - <https://github.com/astral-sh/uv> (fast Python and package installation, venv management, and more)
- Database GUI
  - **Dbeaver**: <https://dbeaver.io/>
  - **VSCode PostgreSQL**: <https://marketplace.visualstudio.com/items?itemName=ms-ossdata.vscode-pgsql>
- **Docker Desktop** or other container management application
  - For mac: <https://docs.docker.com/desktop/setup/install/mac-install/>
  - For windows: <https://docs.docker.com/desktop/setup/install/windows-install/>
  - For linux: <https://docs.docker.com/desktop/setup/install/linux/>
- **AWS CLI** - for interacting with AWS services, like S3.
  - <https://awscli.amazonaws.com/v2/documentation/api/latest/index.html>
  - Installation instructions: <https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html>

### Quickstart

Onboarding can be a little tricky, but this should get you started with a local
version of our pipelines using Airflow inside Docker.
You will need at a minimum: Docker (or equivalent), Just, and direnv (see above
for installation instructions).

```sh
# Install tool dependencies (Docker, Just, direnv. See above.)

# Initialize the development environment (creates .env/.dev.env which is necessary)
just touch-env

# Start the Airflow services
just start-airflow-all

# Respawn the Airflow services
just respawn-airflow-all

# Once the services are running, you should be able to access the Airflow web
# interface at <http://localhost:8080/home> with the following credentials:
# - u: airflow
# - p: airflow

# To stop the Airflow services
just stop-airflow-all

# To see more Justfile commands
just -l
```

### Additional Setup

Though most development is done inside Docker, you may also need a local Python
environment for running tests, formatting, etc.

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

# With uv
# Create a virtual environment for the project
uv venv
# Install the project's dependencies
uv pip install -e ".[dev]"
```

### Warning

Do not put your secrets in the `.envrc` file. They will be visible to anyone who
has access to the repository. Secrets should only be stored in the `.env/`
directory structure.

### Repo Organization

- Core components:
  - [dags](dags) - Airflow DAGs
  - [include](include) - Airflow includes (e.g. SQL commands, etc.)
  - [tests](tests) - Unit tests
- Deployment/Operation files **!Proceed with Caution!** (unless you're doing DevOps, you shouldn't need to modify these)
  - [docker-compose.airflow-dev.yaml](docker-compose.airflow-dev.yaml) - the main Docker compose file, contains many configurations
  - [docker-compose.override.yml](docker-compose.override.yml)
  - [airflow-dev.Dockerfile](airflow-dev.Dockerfile) - local Airflow Dockerfile
  - [common-services.yaml](common-services.yaml)
  - [Dockerfile](Dockerfile) - local Astronomer Dockerfile
  - [minio-init.sh](minio-init.sh) - a script used by our containers to initialize the MinIO bucket (see [below](#minio))
  - [Justfile](Justfile) - like a Makefile, but for general purpose commands
- Astro specific files **!Proceed with Caution!** (unless you're doing DevOps, you shouldn't need to modify these)
  - [.astro](.astro)
  - [Dockerfile](Dockerfile) - Astronomer deployment specifically looks for Dockerfile
  - [requirements.txt](requirements.txt) - Python dependencies for Astronomer deployment and for local Airflow development
  - [packages.txt](packages.txt) - For OS-level packages
  - [airflow_settings.yaml](airflow_settings.yaml) - local Astronomer configs for injecting connections and variables
    (see [here](https://www.astronomer.io/docs/astro/cli/develop-project/))

### Configuration Files and Settings

Much of the configuration is done via environment variables.
Below we list the files used to set these variables (in approximate order of precedence).

- `.envrc` - This file auto-loads environment variables into your shell with
  [direnv](https://direnv.net/) (run `direnv allow` to load the new variables
  after changing `.envrc`). Downstream Docker Compose files will prefer these
  environment variables when configuring the containers.
- `docker-compose.airflow-dev.yaml` - The main Docker Compose file, which
  configures the containers. Many settings are default read from environment
  variables. Many settings are hardcoded and don't need to be touched. It also
  loads the `.env/.dev.env` file by default, though any environment variables
  set in `.envrc` will override the `.dev.env` file.
- `.env/` - This directory contains `.dev.env` and `.prod.env` files. These are
  `.gitignore`'d and are **used to store secrets**. The multiple `.env` files
  strategy is suggested by Astronomer
  [here](https://www.astronomer.io/docs/astro/manage-env-vars#use-multiple-env-files).
- `airflow_settings.yaml` - local Astronomer configs for injecting connections
  and variables (see
  [here](https://www.astronomer.io/docs/astro/cli/develop-project/)).
- Airflow Web GUI Admin -> Variables - These allow you to modify the runtime
  variables. These are useful for changing the behavior of the pipeline at
  runtime without bringing down the Airflow services (e.g. for patching a
  pipeline). The first time you run Airflow, you will need to import the
  contents of `test_variables.json` into the Variables tab. After that, it
  should persist across restarts.

### Making Changes to the Code

- Changing code while Airflow service is deployed may result in unexpected
  behavior.
- If changing branches, stop/kill the service before changing branch.
- If the code are stale and not updating as expected stop and clean existing
  volumes, services and restart.

### Debugging Containers

A few helpful commands for debugging containers:

```sh
# To get into a shell in a running container
docker exec -it airflow-demo-airflow-1 bash

# To see the logs of a running container
docker logs -f airflow-demo-airflow-1

# To view the environment variables that are set in a container
docker exec -it airflow-demo-airflow-1 env

# To view the configuration that is set in a container with the CLI as well
# https://airflow.apache.org/docs/apache-airflow/stable/howto/set-config.html
docker exec -it airflow-demo-airflow-1 airflow config list

# To see the resolved docker compose configuration
docker compose -f docker-compose.airflow-dev.yaml config

# To get into the Postgres container and interact with the database
docker exec -it airflow-demo-postgres-1 psql -U airflow -W airflow
# \l - list databases
# \c airflow - connect to the airflow database (pw: airflow)
# \dt - list tables
# \d+ <table_name> - describe a table
# \dt *. - inspect available schemas
# SET search_path TO your_schema,public; - add your schema to search_path, to avoid qualified names
                                           e.g. your_schema.pull_data_20250530
                                           https://www.postgresql.org/docs/current/ddl-schemas.html#DDL-SCHEMAS-PATH
# \q - quit
# \? - show help
```

### Developing with Astronomer

If you want to test your code closer to production environment, use the astro command.
To start astro's local Airflow rig, along with a potentially useful local container registry,
and supporting service components (via `docker-compose.override.yaml`) from `common-services.yaml`, do:

```shell
just start-astro-all
```

Log in at:

- <http://localhost:8080/home>
- u: admin
- p: admin

To respawn:

```shell
just respawn-astro-all
```

To stop:

```shell
just stop-astro-all
```

### Bug Warning
You can only use either Airflow or Astro setup. If you are using Astro setup and want to switch to base Airflow
```sh
just switch-to-airflow
```
This will kill your current astro setup and prune all dangling volumes, then start base airflow.

Vice versa if you are using base Airflow, and want to switch to Astro:
```sh
just switch-to-astro
```

### Tips
If you have other services using the ports that's used in for airflow 

you can change using [astro cli](https://www.astronomer.io/docs/astro/cli/configure-cli/#set-global-configurations)


for example:
- for DB: `astro config set -g postgres.port 5433` (5432 -> 5433)
- for webserver: `astro config set -g webserver.port 8081` (8080 -> 8081)



### Additional Services

Additional services used for this project.

#### MinIO

[MinIO](https://github.com/minio/minio) is a mock S3 service for local development.

Start sequence:

- MinIO server and storage components are started along with Airflow.
  This gets us a management environment at <http://localhost:9090> accessible with:
  - u: root
  - p: password4321!
- MinIO client session is started along with Airflow.
  This connects to MinIO, creates a new user and keys, and a bucket called `localdev` accessible via `aws s3` cli with:
  - u: localdev
  - p: localdev4321!
- If you have the `aws` cli installed and you load the current `.envrc` you can then access the bucket from your host at `aws s3 ls s3://localdev`.
  - This is useful for verifying that Airflow has written objects in the way you expect, or otherwise insepcting bucket contents.

The Justfile `touch-env` script will create a `.env/.dev.env` file that includes the following environment variables, which are used to configure the MinIO client:

```shell
AWS_ENDPOINT_URL=http://airflow-demo-minio-1:9000
AWS_ACCESS_KEY_ID=localdev
AWS_SECRET_ACCESS_KEY=localdev4321!
AWS_S3_BUCKET=localdev
```

These will ensure that the containers can access the bucket.

The intent is to make it easier to develop against S3-type resources locally, and to emulate S3 usage in the non-dev context, without needing to create a bunch of real test buckets.
There is of course a use case for doing that as well, but hopefully this simple MinIO setup helps somewhat.

You can test that this works by running this DAG [test_minio_bucket](http://localhost:8080/dags/test_minio_bucket/grid).
It curls our Covidcast API metadata endpoint, stores the result in the localdev bucket, and then passes the S3 URL to XCom.

You can even test this on your host machine by running `aws s3 ls s3://localdev` and seeing the contents of the bucket.
However, note that on the host machine, you will need to set the `AWS_ENDPOINT_URL=http://localhost:9000` in order to access the bucket, since `airflow-demo-minio-1` is a name only visible within the container context.

#### Pre-commit hooks

This project comes with [ruff](https://github.com/astral-sh/ruff) and
[precommit](https://pre-commit.com/), which means that every commit will
automatically run linters and formatter and undo the commit if either command
fails. You can install these with the following commands:

```sh
# Installing with uv
uv tool install ruff
uv tool install pre-commit

# Installing with pip (make sure you're in the venv)
pip install ruff
pip install pre-commit

# Install pre-commit hooks
pre-commit install
```

Example output:

```bash
git add dags/delphi_nssp/nssp.py
git commit -m "test"
ruff check...............................................................Passed
ruff-format..............................................................Failed
- hook id: ruff-format
- files were modified by this hook

1 file reformatted

git add dags/delphi_nssp/nssp.py
git commit -m "test"
ruff check...............................................................Passed
ruff-format..............................................................Passed
[notifiable_diease a50512e] test
 1 file changed, 1 insertion(+)
```

If precommit fails on format, it will fix the formatting and you will have to run `git add` again on the changed files, then will pass again.
If you're making quick commits and want to bypass precommit, use `git commit --no-verify`.

### Developing Locally Without Docker !Not recommended!
Due to limitations and conflicts with other methods (astro specifically). 
This method is not recommended; Proceed with caution.

- reference: https://airflow.apache.org/docs/apache-airflow/stable/start.html
#### Setup
Many of the [prerequisites](#prerequisites) are still required.
You will also need to setup a local Python environment and install the project's dependencies.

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
```
```sh
# With uv
# Use uv sync to install the project's dependencies from uv.lock
uv sync
```
Run 
```sh
airflow standalone
```
This will create a home directory which the default `~/airflow` which will create `airflow.cfg`
which expect the dag files to be under the home directory

#### Limitations
- with airflow standalone it can only run using `sequential executor` and sqlite (no / limited parallelism)
  - may not be able to run dags (bottlenecks)
- need to set additional external services
- potential conflicts with astro and vanilla docker compose setup.
  - airflow.cfg will conflict with astro setup.

#### Troubleshooting

- If you're developing on Windows WSL and you run into permissions issues when running Just commands, see [here](https://github.com/casey/just/issues/2702).

### Testing

Refer to current documentation for updated best practices
TDLR; There are generally 3 levels of tests that needs to be considered for specifically for airflow.

#### Unit Tests

There should be unit tests for all custom components: ie) anything in the `dags/common/` module
- [unit tests for hooks](tests%2Fcommon%2Ftest_socrata_hook.py)
- [unit tests for operators](tests%2Fcommon%2Ftest_socrata_operator.py)
- [unit test for helper functions](dags%2Fcommon%2Futils%2Fhelper_functions.py)

There are 2 methods of running: `` pytest tests/common --cov=dags --cov-config=pyproject.toml`` and ``astro dev pytest --env .env/.dev.env``

pytest will run faster than the astro command as it does not build a docker image; However, if airflow functionally are needed (variables, connections, etc) the astro command will be able to accomendate to some degree

ie) [test_import.py](tests%2Ftest_import.py) will fail on pytests (scanning for dag and variable will not be generated)

#### Dag integrity
Airflow scans the dags directory every X unit of time (set by configuration) and therefore
has to be importable. The import time should also not exceed the import timeout limit.

There can also be custom requirements that dags must abide for example: all dags must have tags, etc.

This testing is primarily done through ``astro dev parse --env .env/.dev.env`` which runs
[test_dag_integrity_default.py](.astro%2Ftest_dag_integrity_default.py).

#### Dag structure and dependency
The workflow of the dag or pipeline should be structured as expected and limit unnecessary dependencies.
After checking the functionality and that the dag is properly registered in the dagbag, deploy your code *locally*
with `just start-airflow-all` and check the graph, trigger the dag and check for behaviors.

If you want to not run a docker-compose service, you can set up your local environment and
within every dag, the last few lines should have
```python
...
if __name__ == "__main__":
    dag_name().test()
```
This should allow to run your dag in a single python process. more information in [link](https://airflow.apache.org/docs/apache-airflow/2.6.0/core-concepts/executor/debug.html)

#### Ground rules on test data files:

When writing tests for data pipelines, it's common to use `.csv`/`.txt`/etc. files to store sample data for testing. Here are some guidelines on their use and storage on the repo: 

- Try to use csv and txt formats to keep test data readable as diffs
- Small test files committed to the repo will be in `tests/data/sample/`; small means ~100 lines
- Large test files won't be committed to the repo will be in `tests/data/full/`; large means larger than 200 lines or undiffable binary blobs (like Parquet)
- In general, use discretion on test files, try to minify test files to ~100 lines

#### Profiling
In order to ensure that any optimization is effective, we profile using https://github.com/m1racoli/airflow-memray;
The current limitation is that the package only does profiling on memory usage and not cpu, but it still serves as some sort of benchmark.

In order to profile specific tasks, modify the environment variable in [docker-compose.airflow-dev.yaml](docker-compose.airflow-dev.yaml)
`AIRFLOW__MEMRAY__TASKS: ''`. 

For example:
* if you want to test all pull tasks, `"*pull_data*"`
* if you want to test a specific dag `<dag_id>.*`
* if you want to test a specific task within a specific dag `<dag_id>.<task_id>`

##### Astro local setup
Add the package to requirements.txt:
```
airflow-memray==0.1.1
```

Add these config to your environment variable file (`.env/.dev.env` if you're using `just start-astro-all` to bring astro setup up)
```
AIRFLOW__MEMRAY__BASE_FOLDER=s3://localdev/memray
AIRFLOW__MEMRAY__TASKS=*
AIRFLOW__MEMRAY__STORAGE_CONN_ID=aws_default
```
Adjust `AIRFLOW__MEMRAY__TASKS` in accordance with whatever tasks you want profiled, as described in the examples in Airflow local setup section above.

Check out the Extra Links under Details tab when your task is done running.

## Production Deployment

TODO.
