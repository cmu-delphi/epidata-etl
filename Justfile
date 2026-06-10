#
# Task commands for controlling Astronomer and supporting infrastructure.
#

#
# vars
#
# Astronomer's .env file. You can modify this to suit your needs, though default
# of .dev.env is suggested in most cases.
env_dir := ".env"
env_file := ".dev.env"

#
# Astronomer controls
#
# Start up Astronomer stack with local registry running.


start-astro-all: start-registry touch-env
    astro dev start --env {{env_dir}}/{{env_file}}
    just load-minio-test-data

# Start up Astronomer stack with local registry running and console logging.
start-astro-all-debug: start-registry touch-env
    astro dev start --env {{env_dir}}/{{env_file}} --verbosity debug

# Stop Astronomer stack, keep the local registry.
stop-astro:
    astro dev stop

# Stop Astronomer stack, remove the local registry.
stop-astro-all: stop-registry
    astro dev stop

# Remove Astronomer stack, remove the local registry.
kill-astro-all: kill-registry
    astro dev kill

# Rebuild Astronomer stack
respawn-astro-all: kill-astro-all
    docker volume prune -f
    just start-astro-all

# Drop and recreate the data Postgres database.
clear-data-postgres:
    data_postgres=$(docker ps --filter "name=data-postgres" --format "{{{{.ID}}"); \
    docker exec $data_postgres psql -U postgres -d template1 \
        -c "DROP DATABASE IF EXISTS postgres WITH (FORCE);" \
        -c "CREATE DATABASE postgres;"

# Exec a command in an Astro-managed container, located by Compose service
# name. Astro-managed services (scheduler, api-server, dag-processor, etc.)
# can't pin container_name without breaking Astro CLI's container discovery,
# so reference them this way instead of by a hardcoded container name.
# Note that you might need to double-quote when passing commands into
# a command inside the container.
# Usage: just dexec dag-processor airflow dags list
dexec service +cmd:
    #!/usr/bin/env bash
    cid=$(docker ps -qf "label=com.docker.compose.service={{service}}" -f "name=delphi-etl")
    if [ -z "$cid" ]; then
        echo "No running container for service '{{service}}'." >&2
        exit 1
    fi
    docker exec "$cid" {{cmd}}

# Rebuild Astronomer stack, also dropping and recreating the data Postgres database.
respawn-astro-all-clear-postgres: respawn-astro-all
    just clear-data-postgres

# Resource limited version
start-astro-all-limits: start-registry touch-env
    mv docker-compose.override.yml docker-compose.override.orig.yml
    mv docker-compose.override-compose-limits.yml docker-compose.override.yml
    -astro dev start --env {{env_dir}}/{{env_file}}
    mv docker-compose.override.yml docker-compose.override-compose-limits.yml
    mv docker-compose.override.orig.yml docker-compose.override.yml

respawn-astro-all-limits: kill-astro-all
    docker volume prune -f
    just start-astro-all-limits

#
# Registry
#
# Start just the local registry.
start-registry:
    #!/usr/bin/env bash
    if docker ps | grep -i registry; then
        echo "Registry is already running."
    elif docker ps -a | grep -i registry; then
        docker start registry
    else
        docker run -d -p 127.0.0.1:5002:5000 --name registry registry:2
    fi

# Stop the local registry. Gets rid of built and tagged images as well, so be careful!
stop-registry:
    docker stop registry

# Remove the local registry. Gets rid of built and tagged images as well, so be careful!
kill-registry:
    docker rm -f registry

#
# Minio
#
# Places test data in the Minio bucket. Auto runs on Astro start.
load-minio-test-data:
    #!/usr/bin/env bash
    # Make sure AWS_ENDPOINT_URL is set to Minio in .env/.dev.env before running this.
    if [ -z "$AWS_ENDPOINT_URL" ]; then
        echo "AWS_ENDPOINT_URL is not set. Please set it to Minio's endpoint URL before running this."
        exit 1
    fi

    # Quartz-specific
    current_timestamp=$(date +"%Y_%m_%d_%H_%M")
    aws s3 cp tests/data/sample/quartz/fakequartzdata.csv "s3://localdev/quartz-sars/${current_timestamp}/"
    aws s3 cp tests/data/sample/quartz/fakequartzdata.csv "s3://localdev/quartz-flu/${current_timestamp}/"

    # Copy all .csv.gz and .parquet files from tests/data/full to Minio. This will preserve the directory structure, so make sure the
    # files there reflect how you want them to be on Minio. For instance:
    # e.g. tests/data/full/nssp/20241108/pull_data_20241108T090000.csv.gz -> s3://localdev/nssp/20241108/pull_data_20241108T090000.csv.gz
    # e.g. tests/data/full/geomap/geomapper_crosswalk_20190101.parquet -> s3://localdev/geomap/geomapper_crosswalk_20190101.parquet
    aws s3 cp "tests/data/full" "s3://localdev/" --recursive --exclude "*" --include "*.csv.gz" --include "*.parquet"

    # The geomap crosswalk build reads raw inputs (geocorr_YYYYMMDD.csv[.gz] and
    # census_regions_divisions.csv) directly from S3, so sync those too. Gzipped
    # geocorr exports are already covered by the *.csv.gz rule above; this picks
    # up the plain-.csv inputs (census table and any uncompressed geocorr).
    aws s3 cp "tests/data/full/geomap" "s3://localdev/geomap/" --recursive --exclude "*" --include "*.csv"


# Clear existing bucket. Not always needed, but sometimes handy.
clear-minio-test-data:
    #!/usr/bin/env bash
    aws s3 rm "s3://localdev" --recursive

# Use use this to reload the bucket without restarting the stack.
reload-minio-test-data:
    #!/usr/bin/env bash
    just clear-minio-test-data
    just load-minio-test-data

#
# Troubleshooting
#
# There's a bug in WSL that has something to do with the permissions of the temp
# directories Just uses to run its commands. This is a workaround:
# https://github.com/casey/just/issues/2702
wsl-fix:
    sudo mount -o remount,exec "/run/user/$(id -u)"

#
# Testing
#
# Run tests with host machine's pytest.
pytest:
    pytest tests --cov=dags --cov-config=pyproject.toml --cov-report=term-missing
# Run tests with host machine's pytest.
uv-pytest:
    uv run pytest tests --cov=dags --cov-config=pyproject.toml --cov-report=term-missing

# Run pytest with Astronomer.
astro-pytest:
    astro dev pytest --env .env/.dev.env

# Run development CI/CD tests
local-development-cicd:
    #!/usr/bin/env bash
    if [ ! command -v uv ]; then
        uv run tools/deploy_development.py local-run --verbose --all
    else
        python tools/deploy_development.py local-run --verbose --all
    fi

#
# Environment variables
#
# Setup .env/.dev.env with decent development defaults, if it doesn't already exist.
touch-env:
    #!/usr/bin/env bash
    if [ ! -f {{env_dir}}/{{env_file}} ]; then
        mkdir {{env_dir}}
        touch {{env_dir}}/{{env_file}}
        echo "AWS_ENDPOINT_URL=http://delphi-etl-minio-1:9000" >> {{env_dir}}/{{env_file}}
        echo "AWS_ACCESS_KEY_ID=localdev" >> {{env_dir}}/{{env_file}}
        echo "AWS_SECRET_ACCESS_KEY=localdev4321!" >> {{env_dir}}/{{env_file}}
        echo "AWS_S3_BUCKET=localdev" >> {{env_dir}}/{{env_file}}
        echo "QUARTZ_STASH_S3_BUCKET=localdev" >> {{env_dir}}/{{env_file}}
        echo "RUNTIME_ENVIRONMENT=local" >> {{env_dir}}/{{env_file}}
        echo "{{env_dir}}/{{env_file}} created."
    else
        echo "{{env_dir}}/{{env_file}} already exists."
    fi

# Reload airflow_settings.yaml while Airflow is running.
reload-settings-yaml:
    astro dev object import

format:
    uv run ruff check --fix dags tests
    uv run ruff format dags tests

# Queue up many DAG runs using Astro CLI and a file containing a list of dates.
#
# Usage example: `just make-dag-runs nssp tests/data/full/nssp/pull_data_*.csv.gz`
# For instance: from a list of all the dates in tests/data/full/nssp/pull_data_YYYYMMDD.csv.gz format.
# ls -d tests/data/full/nssp/pull_data_*.csv.gz | grep -oE '[0-9]{8}' > dates.txt
make-dag-runs dag_id dates_file:
    #!/usr/bin/env bash
    if [ -z {{dag_id}} ]; then
        echo "Error: dag_id is not provided."
        exit 1
    fi

    if [ -z {{dates_file}} ]; then
        echo "Error: dates_file is not provided."
        exit 1
    fi

    # This didn't work for some reason, but on the plus side, "is_patch" is only
    # metadata.
    # if [ {{{{is_patch}} -eq 1 ]; then
    #     CONF="--conf '{\"is_patch\": true}'"
    # else
    #     CONF=""
    # fi

    # Note that if a run was already triggered for a given date, it will be
    # skipped if triggered again. To get around this in a very overkill way, use
    # the following command to delete all runs for a given DAG. There might be a
    # better way to do this, but it gets the job done in dev.
    # astro dev run dags delete -y {{dag_id}}

    # Using `airflow dags trigger` instead of `airflow backfill create` because
    # the latter won't allow you to queue more than one run at a time. These
    # runs are classified as manual triggers in the UI, rather than backfill
    # triggers, but our pipelines are fine with that, since patching mode is
    # determined by file date rather than run type.
    grep -v '^ *#' {{dates_file}} | while read -r date; do
        astro dev run dags trigger --logical-date "$date" $CONF {{dag_id}}
    done

    # Saving the backfill approach for posterity.
    # for date in $(cat dates.txt); do
    #     start_date=$date
    #     end_date=$(date -d "$date +1 day" +%Y%m%d)
    #     astro dev run backfill create --dag-id nssp --from-date $start_date --to-date $end_date --max-active-runs 1 # --dry-run
    # done

# This one takes an NSSP csv file and tweaks the percent_visits_influenza column to 0.5.
tweak-pull-file-versioning:
    #!/usr/bin/env bash
    cat tests/data/full/nssp/pull_data_20250606.csv.gz | \
        uv run python -c "import sys, polars as pl; df = pl.read_csv(sys.stdin.buffer).with_columns(percent_visits_influenza = pl.lit(0.25)).write_csv(sys.stdout.buffer)" | \
        gzip | \
        aws s3 cp - s3://localdev/nssp/20250606/pull_data_20250606T150000.csv.gz

# Generates versioning test scenarios, runs them with pytest, and visualizes the results.
test-versioning-scenarios:
    #!/usr/bin/env bash
    # Generate all scenarios.
    uv run tools/generate_test_cases.py generate -s all
    # Visualize each scenario.
    for scenario_name in tests/data/full/versioning/*; do
        echo "Visualizing scenario: $scenario_name"
        scenario_path="tests/data/full/versioning/$scenario_name"
        uv run tools/visualize_versioning.py "$scenario_path" "$scenario_path/expected_timeline.csv" "$scenario_path/visualization.html"
    done
    # Run pytest with coverage.
    uv run pytest tests/common/test_versioning_scenarios.py --cov=dags --cov-config=pyproject.toml --cov-report=term-missing -v

#
# Nowcast R image
#
# Build the nowcast R Docker image.
build-nowcast-r:
    docker build -t nowcast_r:latest nowcast

# Run the nowcast R container locally against the dev Postgres instance.
# All env vars have defaults; override any of them on the command line:
#   REPORT_DATE=2025-01-01 just run-nowcast
#   SIGNAL=confirmed_admissions_flu_ew just run-nowcast
run-nowcast:
    nowcast/run_local.sh

# Fast iteration variant: 1 chain, 50 warmup, 100 sampling iterations.
run-nowcast-fast:
    NOWCAST_FAST_MODE=1 nowcast/run_local.sh

load-nssp-full-minio:
    #!/usr/bin/env bash
    aws s3 cp "tools/nssp_raw_data/nssp_joined/" "s3://localdev/nssp" --recursive

# Regression test revisions: end-to-end versioning regression check between two
# commits. Builds a baseline from `base`, snapshots its versioning tables, then
# rebuilds from `revision` and diffs against that snapshot. Surfaces regressions
# that only show up after a full pipeline run.
#
# - revision: required, the candidate commit/revision to test against the
#   baseline.
# - dag_id: optional, restricts clean-run to pipelines matching this substring
#   (passed through as the tool's --pipeline filter).
# - respawn: opt-in, default off. Set to "true" to rebuild the Astro stack
#   before each pass (slow, but guarantees a clean slate).
# - base: baseline revision, defaults to `development`.
#
# Uses jj when a local .jj directory is present, otherwise falls back to plain
# git checkout.
#
# Usage: just regression-test <revision> [dag_id] [respawn] [base]
regression-test revision dag_id="" respawn="false" base="development":
    #!/usr/bin/env bash
    set -euo pipefail

    checkout() {
        if [ -d .jj ]; then
            jj new "$1"
        else
            git checkout "$1"
        fi
    }

    maybe_respawn() {
        if [ "{{respawn}}" = "true" ]; then
            just respawn-astro-all
        fi
    }

    clean_run() {
        if [ -n "{{dag_id}}" ]; then
            uv run tools/trigger_local.py clean-run --include-geomap --pipeline "{{dag_id}}"
        else
            uv run tools/trigger_local.py clean-run --include-geomap
        fi
    }

    # Baseline pass: run and snapshot the versioning tables.
    checkout "{{base}}"
    maybe_respawn
    clean_run
    uv run tools/trigger_local.py snapshot

    # Candidate pass: run and diff against the baseline snapshot.
    checkout "{{revision}}"
    maybe_respawn
    clean_run
    uv run tools/trigger_local.py compare
