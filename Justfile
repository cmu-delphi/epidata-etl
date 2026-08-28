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
# Git-ignored file of private/secret Airflow Connections, in Airflow's native
# connections-export format. Loaded by `load-airflow-connections`.
conn_file := ".airflow_connections.local.yaml"

#
# Astronomer controls
#
# Start up Astronomer stack with local registry running.


start-astro-all: start-registry touch-env
    just build-nowcast-image
    astro dev stop 2>/dev/null || true
    astro dev start --env {{env_dir}}/{{env_file}} --port 8085
    docker network connect delphi-etl-network registry 2>/dev/null || true
    just load-minio-test-data
    just load-airflow-connections

# Build the nowcast R image and push it to the local registry, so the DinD
# sidecar (which has its own empty image store) can pull it. Re-run after any change to nowcast/.
# Build the nowcast R image; skipped with a message if the delphi-api-nowcasters submodule isn't initialized.
build-nowcast-image:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -f nowcast/delphi-api-nowcasters/DESCRIPTION ]; then
        echo "Skipping nowcast image build: the delphi-api-nowcasters submodule is not initialized."
        exit 0
    fi
    docker build -t localhost:5002/nowcast_r:latest nowcast/
    docker push localhost:5002/nowcast_r:latest

# Start up Astronomer stack with local registry running and console logging.
start-astro-all-debug: start-registry touch-env
    astro dev start --env {{env_dir}}/{{env_file}} --port 8085 --verbosity debug

# Stop Astronomer stack, keep the local registry.
stop-astro:
    astro dev stop

# Stop Astronomer stack, remove the local registry.
stop-astro-all: stop-registry
    astro dev stop

# Remove Astronomer stack, remove the local registry.
# WARNING: astro dev kill removes Docker volumes including Airflow metadata DB (DAG run history, task states).
# ETL data in ./pgdata (bind mount) survives. Use stop-astro / start-astro-all to restart without data loss.
kill-astro-all: kill-registry
    astro dev kill

# Rebuild Astronomer stack from scratch. DESTRUCTIVE: wipes Airflow metadata and all Docker volumes.
respawn-astro-all: kill-astro-all
    docker volume prune -f
    just start-astro-all

# Restart, just rebuilding the container-- useful for dependency updates
restart-astro-all:
    astro dev restart --env .env/.dev.env

# Drop and recreate the data Postgres database.
clear-data-postgres:
    docker exec "$(just _cid data-postgres)" psql -U postgres -d template1 \
        -c "DROP DATABASE IF EXISTS postgres WITH (FORCE);" \
        -c "CREATE DATABASE postgres;"

# Resolve an Astro-managed container id by Compose service name and print it.
# Astro appends a hash to container names, so the stable handle is the service
# label (also why these services can't pin container_name without breaking Astro
# CLI's container discovery). Exits non-zero with a message if nothing matches,
# so callers can do `cid=$(just _cid <service>)` under `set -e` for a clean
# failure. The leading underscore keeps it out of `just --list`.
_cid service:
    #!/usr/bin/env bash
    cid=$(docker ps -qf "label=com.docker.compose.service={{service}}" -f "name=delphi-etl")
    if [ -z "$cid" ]; then
        echo "No running container for service '{{service}}' — is the Astro stack up?" >&2
        exit 1
    fi
    echo "$cid"

# Kill all containers running inside the nowcast DinD sidecar.
kill-nowcast-jobs:
    #!/usr/bin/env bash
    set -euo pipefail
    cid=$(just _cid nowcast-docker)
    docker exec "$cid" sh -c 'docker ps -q | xargs -r docker kill'

# Rebuild Astronomer stack, also dropping and recreating the data Postgres database.
respawn-astro-all-clear-postgres: respawn-astro-all
    just clear-data-postgres

# Resource limited version
start-astro-all-limits: start-registry touch-env
    mv docker-compose.override.yml docker-compose.override.orig.yml
    mv docker-compose.override-compose-limits.yml docker-compose.override.yml
    -astro dev start --env {{env_dir}}/{{env_file}} --port 8085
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

    # Wait for MinIO to accept the localdev credentials before uploading.
    echo "Waiting for MinIO to be ready..."
    until aws s3 ls s3://localdev/ &>/dev/null; do
        sleep 2
    done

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
        echo "SKIP_ACQUISITION=true" >> {{env_dir}}/{{env_file}}
        echo "SLEEPCYCLE_DP_SECRET_KEY=local-dev-only-not-a-real-secret-key" >> {{env_dir}}/{{env_file}}
        echo "NICKEL_DP_SECRET_KEY=local-dev-only-not-a-real-secret-key" >> {{env_dir}}/{{env_file}}
        echo "{{env_dir}}/{{env_file}} created."
    else
        echo "{{env_dir}}/{{env_file}} already exists."
    fi

# Reload airflow_settings.yaml while Airflow is running.
reload-settings-yaml:
    astro dev object import

# Load private/secret Airflow Connections into a running stack from a git-ignored
# YAML file, no restart required. Uses Airflow's native bulk import inside the
# dag-processor container — NOT `astro dev object import`, which silently ignores
# a non-default --settings-file. The file is Airflow's connections-export format
# (a map keyed by conn_id), so multi-line secrets like PEM keys go in YAML block
# scalars (|) with zero escaping. --overwrite upserts, so re-run after edits.
#
# Seed/refresh the file from what's already loaded with `just dump-airflow-connections`.
load-airflow-connections:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -f {{conn_file}} ]; then
        echo "{{conn_file}} not found — nothing to load."
        echo "Create it (git-ignored) with 'just dump-airflow-connections'."
        exit 0
    fi

    cid=$(just _cid dag-processor)

    # Stream the file in as the exec user, rather than `docker cp` (which lands a
    # root-owned file the non-root exec user then can't truncate or delete from
    # sticky /tmp). mktemp gives a unique, exec-user-owned path; the .yaml suffix
    # matters because `connections import` infers the format from the extension.
    tmp=$(docker exec "$cid" mktemp --suffix=.yaml)
    docker exec -i "$cid" sh -c "cat > $tmp" < {{conn_file}}
    out=$(docker exec "$cid" airflow connections import --overwrite "$tmp" 2>&1)
    docker exec "$cid" rm -f "$tmp"
    # Surface just the per-connection result lines; drop the alembic/plugin noise.
    echo "$out" | grep -E '^Imported connection' || echo "$out"

# Dump all currently-defined Airflow Connections from the running stack into the
# git-ignored secrets file — seed it after wiring connections up in the UI, or
# refresh it whenever they change. Exports to a file inside the container because
# `connections export -` interleaves CLI logs into stdout; we cat the clean file
# back out. Writes via a temp file so a failed dump can't clobber a good one.
dump-airflow-connections:
    #!/usr/bin/env bash
    set -euo pipefail
    cid=$(just _cid dag-processor)

    tmp=$(mktemp)
    docker exec "$cid" sh -c 'f=$(mktemp --suffix=.yaml); airflow connections export "$f" >/dev/null 2>&1; cat "$f"; rm -f "$f"' > "$tmp"
    mv "$tmp" {{conn_file}}
    echo "Wrote $(grep -cE '^[^[:space:]]' {{conn_file}}) connections to {{conn_file}}"

format:
    uv run ruff check --fix dags tests
    uv run ruff format dags tests

#
# Notebooks
#
# Marimo notebook sources live in include/. Output HTML goes to notebooks/ (gitignored).
# Render a marimo notebook to HTML. Output defaults to notebooks/<basename>.html.
# Usage: just render-notebook include/nowcasting/evaluation_notebook.md [out.html]
render-notebook notebook output="":
    #!/usr/bin/env bash
    set -euo pipefail
    notebook="{{notebook}}"
    out="{{output}}"
    if [ -z "$out" ]; then
        out="notebooks/$(basename "${notebook%.*}").html"
    fi
    mkdir -p "$(dirname "$out")"
    uvx marimo export html --sandbox "$notebook" -o "$out" -f
    echo "Rendered to $out"

# Serve locally-generated evaluation notebooks over HTTP.
# Open http://localhost:8765 in a browser after running.
serve-local port="8765":
    uv run python -m http.server {{port}} --directory notebooks

# Show outdated packages, filtered to just the ones pinned in requirements.txt.
# The trailing whitespace match (not \b) anchors to the end of the package
# column, so e.g. `polars` won't drag in `polars-runtime-32`.
outdated:
    #!/usr/bin/env bash
    uv pip list --outdated | grep -iE "^($(grep -oiE '^[a-z0-9][a-z0-9._-]*' requirements.txt | paste -sd'|'))[[:space:]]"
    echo ""
    echo "See https://www.astronomer.io/docs/runtime/runtime-release-notes/ for Astro Runtime updates."
    echo "See https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html for Airflow updates."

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
# Regenerate nowcast/renv.lock. Run when R package dependencies change.
build-nowcast-renv:
    docker run --rm -it -v "$(pwd)/nowcast:/app" -w /app rocker/tidyverse:4.5.3 Rscript install_packages.R

build-nowcast-r:
    docker build -t nowcast_r:latest nowcast

# Run a nowcast model locally against the dev Postgres instance.
# Usage: just run-nowcast epinowcast
#        just run-nowcast delphirf --signal confirmed_admissions_flu_ew
# Run a nowcast model locally. All args are forwarded to run_nowcast.R.
# Examples:
#   just run-nowcast --help
#   just run-nowcast --model delphirf
#   just run-nowcast --model epinowcast --signal confirmed_admissions_flu_ew
run-nowcast *args="--model epinowcast":
    nowcast/run_local.sh {{args}}

# Fast iteration variant (epinowcast only): 1 chain, 50 warmup, 100 sampling.
run-nowcast-fast *args="--model epinowcast":
    NOWCAST_FAST_MODE=1 nowcast/run_local.sh {{args}}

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
# The trigger_local.py harness itself is pinned from the invoking revision
# (copied to a temp path before either checkout) so both passes share
# identical failure detection and diff logic, regardless of what version of
# the tool `base` or `revision` happen to contain.
#
# Usage: just regression-test <revision> [dag_id] [respawn] [base]
regression-test revision dag_id="" respawn="false" base="development":
    #!/usr/bin/env bash
    set -euo pipefail

    # Pin the harness before switching revisions: it's self-contained
    # (stdlib + typer + requests), so a copy survives checkouts untouched.
    harness="$(mktemp -d)/trigger_local.py"
    cp tools/trigger_local.py "$harness"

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
            uv run "$harness" clean-run --include-geomap --pipeline "{{dag_id}}"
        else
            uv run "$harness" clean-run --include-geomap
        fi
    }

    # snapshot/compare --dag-id filters on versioned-table qualified names, not dag ids, but
    # pipeline-name arguments (e.g. "nssp", "claims_data") match both, so this reuses dag_id.
    snapshot() {
        if [ -n "{{dag_id}}" ]; then
            uv run "$harness" snapshot --dag-id "{{dag_id}}"
        else
            uv run "$harness" snapshot
        fi
    }

    compare() {
        if [ -n "{{dag_id}}" ]; then
            uv run "$harness" compare --dag-id "{{dag_id}}"
        else
            uv run "$harness" compare
        fi
    }

    # Baseline pass: run and snapshot the versioning tables.
    checkout "{{base}}"
    maybe_respawn
    clean_run
    snapshot

    # Candidate pass: run and diff against the baseline snapshot.
    checkout "{{revision}}"
    maybe_respawn
    clean_run
    compare
