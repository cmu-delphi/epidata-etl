# Airflow Demo Environment

An evolving environment for running Airflow or Astronomer locally for development and exploration purposes.

## Setup

### Prerequisites

- **Docker** (highly suggested!) or other compatible container system that supports `docker compose` version 2.20+.

- **direnv** - Local environment management and useful for keeping and sharing basic development configurations.
  - <https://direnv.net/>
  - <https://direnv.net/docs/installation.html>

- **Just** - Handy for running tasks and creating simple start/stop commands for complicated things.
  - <https://github.com/casey/just>

- **Astro** - Astronomer CLI
  - <https://www.astronomer.io/docs/astro/cli/install-cli/>

## Basic usage

### Environment variables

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

To start astro's local Airflow rig, along with a potentially useful local container registry, and supporting service components (via `docker-compose.override.yaml`) from `common-services.yaml`, do:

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

## Supporting service components

### MinIO

Multi-purpose open source object storage, but we'll mostly use it for local S3-compatible development storage.

<https://min.io/product/s3-compatibility>

Startup sequence:

- MinIO server and storage components are started along with Airflow.
  - This gets us a management environment at http:/localhost:9090 accessible with:
    - u: root
    - p: password4321!
- MinIO client session is started along with Airflow.
  - This connects to MinIO, creates a new user and keys, and a bucket called `localdev` accessible via `aws s3` cli with:
    - u: localdev
    - p: localdev4321!

Once the above is set you can use the bucket in variouis ways.

Simple usage from your localhost:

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
