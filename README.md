# Delphi indicator pipeline
A ETL pipeline serving epidemiological data using Airflow

## Getting Started

Read through the airflow tutorial along with source documentation for unfamiliar tools before proceeding.

### Airflow and Concepts
Make sure to understand the fundamental concepts of airflow before proceeding:
[Airflow tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/fundamentals.html)

### Optional Readings
- [Airflow concepts](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/index.html)
- [Airflow best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Airflow testing](https://www.astronomer.io/docs/learn/testing-airflow/)
- [Airflow more testing](https://www.astronomer.io/blog/testing-your-apache-airflow-dags/)
- [Astronomer CLI](https://www.astronomer.io/docs/astro/cli/develop-project)
- [Astronomer tutorial](https://www.astronomer.io/docs/learn/)

---

## Table of Contents 
<!-- TOC -->
- [Delphi indicator pipeline](#delphi-indicator-pipeline)
  - [Getting Started](#getting-started)
    - [Airflow and Concepts](#airflow-and-concepts)
    - [Optional Readings](#optional-readings)
  - [Table of Contents](#table-of-contents)
  - [Installation](#installation)
    - [Prerequisites](#prerequisites)
      - [Usage](#usage)
      - [Development](#development)
  - [Basic Usage](#basic-usage)
    - [Setting Configuration](#setting-configuration)
      - [Environment variables](#environment-variables)
        - [Notes](#notes)
    - [Starting Airflow](#starting-airflow)
      - [CAUTION](#caution)
    - [Starting Astro](#starting-astro)
    - [Bug Warning](#bug-warning)
    - [Additional Services](#additional-services)
      - [MinIO -- S3 alternative for local development](#minio----s3-alternative-for-local-development)
        - [Startup sequence](#startup-sequence)
        - [Usage](#usage-1)
      - [Memray](#memray)
  - [Development](#development-1)
    - [Setup](#setup)
    - [Organization](#organization)
      - [Core Components](#core-components)
      - [Deployment/Operation files **!Proceed with Caution!**](#deploymentoperation-files-proceed-with-caution)
      - [Astro specific files **!Proceed with Caution!**](#astro-specific-files-proceed-with-caution)
      - [Vanilla Airflow specific files **!Proceed with Caution!**](#vanilla-airflow-specific-files-proceed-with-caution)
    - [Linting and Formatting](#linting-and-formatting)
    - [Testing](#testing)
      - [Unit Tests](#unit-tests)
      - [Dag integrity](#dag-integrity)
      - [Dag structure and dependency](#dag-structure-and-dependency)
<!-- TOC -->


---

## Installation

### Prerequisites

#### Usage
- **Docker** (highly suggested!) or other compatible container system that supports `docker compose` version 2.20+.
  - Docker Engine
    - <https://docs.docker.com/engine/install/>

- **Astro** - Astronomer CLI
  - <https://www.astronomer.io/docs/astro/cli/install-cli/>

- **direnv** - Local environment management and useful for keeping and sharing basic development configurations.
  - <https://direnv.net/>
  - <https://direnv.net/docs/installation.html>

- **Just** - Handy for running tasks and creating simple start/stop commands for complicated things.
  - <https://github.com/casey/just>

#### Development 
- **Pyenv** - (high suggested) or other python version management 
  - <https://github.com/pyenv/pyenv> 
  - <https://github.com/pyenv/pyenv-virtualenv> (needed for pyenv virtualenv command)
- Database GUI
  - Dbeaver: <https://dbeaver.io/>
- Docker Desktop or other container management application
  - For mac: <https://docs.docker.com/desktop/setup/install/mac-install/>
  - For windows: <https://docs.docker.com/desktop/setup/install/windows-install/>
  - For linux: <https://docs.docker.com/desktop/setup/install/linux/>

---

## Basic Usage
### Setting Configuration
Refer to the latest airflow documentation [link](https://airflow.apache.org/docs/apache-airflow/stable/howto/set-config.html)

#### Environment variables
Environment variable is the first in the order of precendence for configuration options. 

##### Notes
- Keep shareable env vars in `.envrc`. This can be committed to the repo and loaded with `direnv allow`. It should contain useful and common config that everyone can/should use.

- Keep everything else (like secrets and such) in .env/ directory structure and share between friends via non-public channels as necessary.
  - The multiple .env file is a strategy suggested by Astronomer [here](https://www.astronomer.io/docs/astro/manage-env-vars#use-multiple-env-files).
- Currently `.env/.dev.env` is configured to be used by Airflow's Docker Compose file.
  - Ex:

    ```shell
        .env
        └── .dev.env
    ```


### Starting Airflow

If you want to test your code and dynamically change without having to redeploy the docker services, use airflow.

#### CAUTION
- changing code while the airflow service is deploy may result in unexpected behavior. 
- If changing branches, stop/kill the service before changing branch. 
- If the code are stale and not updating as expected stop and clean existing volumes, services and restart

To start Airflow, along with a potentially useful local container registry, and everything in `docker-compose.yaml` and supporting service components from `common-services.yaml`, do:

```shell
just start-airflow-all
```

Log in at:

- <http://localhost:8080/home>
- u: airflow
- p: airflow

To stop:

```shell
just stop-airflow-all
```

### Starting Astro

If you want to test your code closer to production environment*, use the astro command.
To start astro's local Airflow rig, along with a potentially useful local container registry, 
and supporting service components (via `docker-compose.override.yaml`) from `common-services.yaml`, do:

```shell
just start-astro-all
```

Log in at:

- <http://localhost:8080/home>
- u: admin
- p: admin

To stop:

```shell
just stop-astro-all
```

You can use `just -l` to see other commands. Modify the Justfile as necessary to add new ones.

### Bug Warning
You can only use either Airflow or Astro setup. If you are using Astro setup and want to switch to base Airflow
```
just switch-to-airflow
```
This will kill your current astro setup and prune all dangling volumes, then start base airflow.

Vice versa if you are using base Airflow, and want to switch to Astro:
```
just switch-to-astro
```

### Additional Services

In addition to the core services that is used for airflow, there are additional services used for this project

#### [MinIO](https://github.com/minio/minio) -- S3 alternative for local development

##### Startup sequence
  - MinIO server and storage components are started along with Airflow.
    - This gets us a management environment at http:/localhost:9090 accessible with:
      - u: root
      - p: password4321!
  - MinIO client session is started along with Airflow.
    - This connects to MinIO, creates a new user and keys, and a bucket called `localdev` accessible via `aws s3` cli with:
      - u: localdev
      - p: localdev4321!

##### Usage

- If you have the `aws` cli installed and you load the current `.envrc` you can then access the bucket from your host at `aws s3 ls s3://localdev`.
  - This is useful for verifying that Airflow has written objects in the way you expect, or otherwise insepcting bucket contents.

Simple usage from Airflow context:

- If you add something like this to to `.env/.dev.env`

  ```shell
  #
  # Local development environment variables.
  #
  # MinIO localdev bucket in the container context.
  # See direnv and `.envrc` for access outside of the container context.
  #
  AWS_S3_BUCKET=localdev
  AWS_ENDPOINT_URL=http://minio:9000
  AWS_ACCESS_KEY_ID=localdev
  AWS_SECRET_ACCESS_KEY=localdev4321!
  ```

  then you can access the bucket via envvars in DAGS. Or probably/likely (as yet untested) create an Airflow connection for it.

  The intent is to make it easier to develop against S3-type resources locally, and to emulate S3 usage in the non-dev context, without needing to create a bunch of real test buckets. There is of course a use case for doing that as well, but hopefully this simple MinIO setup helps somewhat.

  You can test that this works by running this DAG:

  - [test_minio_bucket](http://localhost:8080/dags/test_minio_bucket/grid)

  It curls our Covidcast API metadata endpoint, stores the result in the localdev bucket, and then passes the S3 URL to XCom.

---

#### Memray
Profiling Airflow tasks with Memray: https://github.com/m1racoli/airflow-memray
This does not work on astro setup for now.
In order to use memray on specific task, change `AIRFLOW__MEMRAY__TASKS` value to `<dag_id>.<task_id>`. Set it to "*" to profile all tasks.
## Development

### Setup 
After installing the [prerequisites](#Prerequisites) and ensuring they are installed properly

1. Set up virtual environment
   If using pyenv
    ```bash
     pyenv install 3.12
     pyenv virtualenv 3.12 [name]
     
     # in the project root directory
     pyenv local [name]
     # once confirmed that the virtual environment is active
      pip install -e ".[dev]"
    ```
    refer to the official documentation for up-to-date instruction
    pip install
2. set up precommit
   ``precommit install``

### Organization

#### Core Components 
Primary areas of the codebase you will mainly interact.
* [dags](dags)
* [include](include)
* [tests](tests)
* [requirements.txt](requirements.txt)

#### Deployment/Operation files **!Proceed with Caution!** 
Unless you know what you're doing you shouldn't need to touch these files
* [common-services.yaml](common-services.yaml)
* [airflow-dev.Dockerfile](airflow-dev.Dockerfile)
* [airflow-dev.Dockerfile.dockerignore](airflow-dev.Dockerfile.dockerignore)
* [Dockerfile](Dockerfile)
* [docker-compose.airflow-dev.yaml](docker-compose.airflow-dev.yaml)
* [docker-compose.override.yml](docker-compose.override.yml)
* [minio-init.sh](minio-init.sh)
* [.github](.github)
* [Justfile](Justfile)

#### Astro specific files **!Proceed with Caution!** 
* [.astro](.astro)
* [Dockerfile](Dockerfile) # Astronomer deployment specifically looks for Dockerfile
* [requirements.txt](requirements.txt) # Astronomer deployment specifically looks for requirements.txt
* [test_variables.json](test_variables.json) # injecting variables for `astro dev pytest`
* [packages.txt](packages.txt) # For OS-level packages

#### Vanilla Airflow specific files **!Proceed with Caution!** 
* [airflow-dev.Dockerfile](airflow-dev.Dockerfile) 
* [docker-compose.airflow-dev.yaml](docker-compose.airflow-dev.yaml)

### Linting and Formatting

This project comes with ruff and precommit, which means that every commit 
will automatically run linters and formatter and undo the commit if either command fails

For further explaination check out: [ruff](https://github.com/astral-sh/ruff) 

Example:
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

in the case where precommit fails on format, 
it will fix the formatting and you will have to run `git add` again on the changed files, then will pass again

### Testing 

Refer to current documentation for updated best practices 
TDLR; There are generally 3 levels of tests that needs to be considered for specifically for airflow.


#### Unit Tests

There should be unit tests for all custom components: ie) anything in the `dags/common/` module
  - [unit tests for hooks](tests%2Fcommon%2Ftest_socrata_hook.py)
  - [unit tests for operators](tests%2Fcommon%2Ftest_socrata_operator.py)
  - [unit test for helper functions](dags%2Fcommon%2Futils%2Fhelper_functions.py)

There are 2 methods of running: ``pytest --cov --cov-config=.coveragerc tests/common`` and ``astro dev pytest --env .env/.dev.env``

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

#### Profiling
In order to ensure that any optimization is effective, we profile using https://github.com/m1racoli/airflow-memray;
The current limitation is that the package only does profiling on memory usage and not cpu, but it still serves as some sort of benchmark.

In order to profile specific tasks, modify the environment variable in [docker-compose.airflow-dev.yaml](docker-compose.airflow-dev.yaml)
`AIRFLOW__MEMRAY__TASKS: ''`. 
For example:
* if you want to test all pull tasks, `"*pull_data*"`
* if you want to test a specific dag `<dag_id>.*`
* if you want to test a specific task within a specific dag `<dag_id>.<task_id>`




