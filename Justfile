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

load-pgcrypto:
    docker exec -i $(docker ps -qf name=data-postgres) psql -U postgres -d postgres -c "CREATE EXTENSION IF NOT EXISTS pgcrypto;"

start-astro-all: start-registry touch-env && load-pgcrypto
    just build-local-netdebug
    just build-nowcast-image
    astro dev start --env {{env_dir}}/{{env_file}}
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
    docker build --pull -t localhost:5002/nowcast_r:latest nowcast/
    docker push localhost:5002/nowcast_r:latest

# Start up Astronomer stack with local registry running and console logging.
start-astro-all-debug: start-registry touch-env
    just build-local-netdebug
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

# Restart, just rebuilding the container-- useful for dependency updates
restart-astro-all:
    astro dev restart --env .env/.dev.env

# Drop and recreate the data Postgres database.
clear-data-postgres: && load-pgcrypto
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

# Rebuild Astronomer stack, also dropping and recreating the data Postgres database.
respawn-astro-all-clear-postgres: respawn-astro-all
    just clear-data-postgres

# Resource limited version
start-astro-all-limits: start-registry touch-env
    just build-local-netdebug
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

    # Wait for MinIO to accept the localdev credentials before uploading.
    echo "Waiting for MinIO to be ready..."
    until aws s3 ls s3://localdev/ &>/dev/null; do
        sleep 2
    done

    # Quartz stash drops
    current_timestamp=$(date +"%Y_%m_%d_%H_%M")
    aws s3 cp tests/data/sample/quartz/fakequartzdata.csv "s3://localdev/quartz-stash/covid/${current_timestamp}/"
    aws s3 cp tests/data/sample/quartz/fakequartzdata.csv "s3://localdev/quartz-stash/flu/${current_timestamp}/"

    # Copy all .csv.gz and .parquet files from tests/data/full to Minio. This will preserve the directory structure, so make sure the
    # files there reflect how you want them to be on Minio. For instance:
    # e.g. tests/data/full/nssp/20241108/pull_data_20241108T090000.csv.gz -> s3://localdev/nssp/20241108/pull_data_20241108T090000.csv.gz
    # e.g. tests/data/full/geomap/geomapper_crosswalk_20190101.parquet -> s3://localdev/geomap/geomapper_crosswalk_20190101.parquet
    aws s3 cp "tests/data/full" "s3://localdev/" --recursive --exclude "*" --include "*.csv.gz" --include "*.parquet"

    # The geomap crosswalk build reads raw inputs (geocorr_YYYYMMDD.csv[.gz] and
    # census_regions_divisions.csv) directly from S3, so sync those too. Gzipped
    # geocorr exports are already covered by the *.csv.gz rule above; this picks
    # up the plain-.csv inputs (census table and any uncompressed geocorr) and the
    # .xls/.xlsx source caches under sources/.
    aws s3 cp "tests/data/full/geomap" "s3://localdev/geomap/" --recursive --exclude "*" --include "*.csv" --include "*.xls" --include "*.xlsx"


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
# Testing
#
# Run tests in the project's uv environment.
pytest:
    uv run pytest tests --cov=dags --cov-config=pyproject.toml --cov-report=term-missing

# Run pytest with Astronomer.
astro-pytest:
    astro dev pytest --env .env/.dev.env

# Seconds, versus the image rebuild `astro dev parse` does (see tests/common/test_dag_parse.py).
# Parse every DAG on the host with CI's os.getenv mocking.
parse:
    uv run pytest tests/common/test_dag_parse.py -q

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
        echo "NICKEL_DP_SOURCE_KEY_BASE=nickel" >> {{env_dir}}/{{env_file}}
        echo "QUARTZ_STASH_S3_BUCKET=localdev" >> {{env_dir}}/{{env_file}}
        echo "RUNTIME_ENVIRONMENT=local" >> {{env_dir}}/{{env_file}}
        echo "SKIP_ACQUISITION=true" >> {{env_dir}}/{{env_file}}
        echo "SLEEPCYCLE_DP_SECRET_KEY=local-dev-only-not-a-real-secret-key" >> {{env_dir}}/{{env_file}}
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
# Marimo notebooks live in notebooks/. Each one is a standalone .py or .md file
# with inline PEP 723 deps -- no project dependency needed.  Render a marimo
# notebook to a static HTML file, alongside the source by default. Usage:
# just render-notebook notebooks/foo.py [out.html]
render-notebook notebook output="":
    #!/usr/bin/env bash
    set -euo pipefail
    notebook="{{notebook}}"
    out="{{output}}"
    if [ -z "$out" ]; then
        out="${notebook%.*}.html"
    fi
    uvx marimo export html --sandbox "$notebook" -o "$out" -f
    echo "Rendered to $out"

# Show outdated packages, filtered to just the ones pinned in requirements.txt.
# The trailing whitespace match (not \b) anchors to the end of the package
# column, so e.g. `polars` won't drag in `polars-runtime-32`.
outdated:
    #!/usr/bin/env bash
    uv pip list --outdated | grep -iE "^($(grep -oiE '^[a-z0-9][a-z0-9._-]*' requirements.txt | paste -sd'|'))[[:space:]]"
    echo ""
    echo "See https://www.astronomer.io/docs/runtime/runtime-release-notes/ for Astro Runtime updates."
    echo "See https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html for Airflow updates."

#
# Nowcast R image
#
# Regenerate nowcast/renv.lock. Run when R package dependencies change.
build-nowcast-renv:
    docker run --rm -it -v "$(pwd)/nowcast:/app" -w /app rocker/tidyverse:4.5.3 Rscript install_packages.R

build-nowcast-r: start-registry
    docker build --pull -t nowcast_r:latest nowcast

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
# - base: baseline revision, defaults to `dev@origin` (`origin/dev` under git).
#
# Uses jj when a local .jj directory is present, otherwise falls back to plain
# git checkout.
#
# The `etl regression` harness (tools/etl.py + tools/etlkit/) is pinned from the
# invoking revision (copied to a temp dir before either checkout) so both passes
# share identical failure detection and diff logic, regardless of what version
# of the tool `base` or `revision` happen to contain.
#
# Usage: just regression-test <revision> [dag_id] [respawn] [base]
regression-test revision dag_id="" respawn="false" base="dev@origin":
    #!/usr/bin/env bash
    set -euo pipefail

    # Pin the harness before switching revisions. tools/etl.py only imports
    # tools/etlkit/, so a copy of the two survives checkouts untouched.
    pinned="$(mktemp -d)"
    mkdir -p "$pinned/tools"
    cp tools/etl.py "$pinned/tools/"
    cp -r tools/etlkit "$pinned/tools/"
    harness() { uv run "$pinned/tools/etl.py" regression "$@"; }

    checkout() {
        if [ -d .jj ]; then
            jj new "$1"
        else
            # jj remote syntax (dev@origin) becomes origin/dev.
            case "$1" in
                *@origin) git checkout "origin/${1%@origin}" ;;
                *) git checkout "$1" ;;
            esac
        fi
    }

    maybe_respawn() {
        if [ "{{respawn}}" = "true" ]; then
            just respawn-astro-all
        fi
    }

    clean_run() {
        if [ -n "{{dag_id}}" ]; then
            harness clean-run --include-geomap --pipeline "{{dag_id}}"
        else
            harness clean-run --include-geomap
        fi
    }

    # snapshot/compare --dag-id filters on versioned-table qualified names, not dag ids, but
    # pipeline-name arguments (e.g. "nssp", "claims_data") match both, so this reuses dag_id.
    snapshot() {
        if [ -n "{{dag_id}}" ]; then
            harness snapshot --dag-id "{{dag_id}}"
        else
            harness snapshot
        fi
    }

    compare() {
        if [ -n "{{dag_id}}" ]; then
            harness compare --dag-id "{{dag_id}}"
        else
            harness compare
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

#
# Ops CLI
#
# Check that the ops tools' prerequisites are installed and credentials are loaded. Prints
# an install hint per missing tool (macOS/Linux). Never prints a credential value.
doctor:
    #!/usr/bin/env bash
    set -uo pipefail
    fail=0
    case "$(uname -s)" in Darwin) os=mac ;; *) os=linux ;; esac

    ok()   { printf '  ok       %s\n' "$1"; }
    miss() { printf '  MISSING  %s\n           %s\n' "$1" "$2"; fail=1; }
    opt()  { printf '  unset    %s (optional: %s)\n' "$1" "$2"; }

    # hint <tool>: the install command for this OS.
    hint() {
        if [ "$os" = mac ]; then
            case "$1" in
                uv|just|awscli|direnv|rclone) echo "brew install $1" ;;
                astro)  echo "brew install astro" ;;
                docker) echo "install Docker Desktop (https://docs.docker.com/desktop/)" ;;
            esac
        else
            case "$1" in
                uv)     echo "curl -LsSf https://astral.sh/uv/install.sh | sh" ;;
                just)   echo "uv tool install rust-just" ;;
                awscli) echo "AWS CLI v2 installer: https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html (pip/uv only have v1)" ;;
                astro)  echo "curl -sSL install.astronomer.io | sudo bash -s" ;;
                docker) echo "install docker via your package manager and add yourself to the docker group" ;;
                *)      echo "install $1 via your package manager (apt/dnf/pacman)" ;;
            esac
        fi
    }

    # need <binary> <package> <what it's for>
    need() {
        if command -v "$1" >/dev/null 2>&1; then ok "$1 ($3)"; else miss "$1 ($3)" "$(hint "$2")"; fi
    }
    # env_set <VAR>: set and non-empty, without printing the value.
    env_set() { [ -n "${!1:-}" ]; }

    echo "Tools"
    need uv uv "runs tools/etl.py with its inline deps"
    need just just "task runner"
    need aws awscli "S3 recipes in the Justfile"
    need direnv direnv "loads .envrc credentials"
    echo
    echo "Local Airflow stack (regression harness, start-astro-all)"
    need docker docker "containers"
    need astro astro "Astronomer CLI"
    echo
    echo "Python"
    if command -v uv >/dev/null 2>&1; then
        if py="$(uv python find '>=3.12' 2>/dev/null)"; then ok "python >=3.12 ($py)"; else miss "python >=3.12" "uv python install 3.12"; fi
        if uv run --quiet tools/etl.py --help >/dev/null 2>&1; then ok "tools/etl.py deps resolve"; else miss "tools/etl.py deps resolve" "run: uv run tools/etl.py --help"; fi
    fi
    echo
    echo "Credentials (values are never printed)"
    if env_set DIRENV_DIR; then ok "direnv has loaded .envrc"; else miss "direnv has loaded .envrc" "run: direnv allow (and hook direnv into your shell)"; fi
    for p in DEV PROD; do
        unset_vars=""
        for k in HOST USER PASSWORD; do env_set "${p}_${k}" || unset_vars="$unset_vars ${p}_${k}"; done
        if [ -z "$unset_vars" ]; then ok "${p}_HOST/_USER/_PASSWORD"; else opt "${unset_vars# }" "--profile $(echo "$p" | tr A-Z a-z) Postgres"; fi
    done
    if command -v aws >/dev/null 2>&1; then
        profiles="$(aws configure list-profiles 2>/dev/null || true)"
        for ap in delphi-etl-development delphi-etl-production; do
            if printf '%s\n' "$profiles" | grep -qx "$ap"; then ok "aws profile $ap"; else opt "aws profile $ap" "dev/prod S3; add it to ~/.aws/credentials"; fi
        done
    fi
    env_set ASTRO_API_TOKEN || env_set EPIDATA_ETL_DATA_OPS_WORKSPACE_AUTHOR_TOKEN \
        && ok "Astro API token" || opt "ASTRO_API_TOKEN" "etl airflow trigger against Astronomer"
    claims=""
    for k in CLAIMS_HOST CLAIMS_USER CLAIMS_PASS; do env_set "$k" || claims="$claims $k"; done
    if [ -z "$claims" ]; then ok "CLAIMS_HOST/_USER/_PASS"; else opt "${claims# }" "etl sftp"; fi
    echo
    if [ "$fail" -ne 0 ]; then echo "Some required items are missing; see hints above."; exit 1; fi
    echo "All required items present."

# Run tools/etl.py (Postgres, S3, SFTP, Airflow), e.g. `just etl pg sql 'select 1'`.
[positional-arguments]
etl *args:
    uv run tools/etl.py "$@"

#
# Raw buckets: dev and prod pull independently, so dev's raw files drift from prod's.
# s3-promote and s3-reset-dev are dry runs unless you pass --no-dry-run.
#
# Per-source dev vs prod key counts.
s3-drift *args:
    uv run tools/etl.py s3 drift {{args}}

# Copy dev's raw files for a source into prod, once, when its DAG goes to prod. Only adds.
s3-promote source *args:
    uv run tools/etl.py s3 sync dev:{{source}}/ prod:{{source}}/ {{args}}

# Replace dev's raw files for a source with prod's. Rebuild the dev tables for it afterwards.
s3-reset-dev source *args:
    uv run tools/etl.py s3 sync prod:{{source}}/ dev:{{source}}/ --delete {{args}}

# jrecord/nettools is unmaintained and will never get a fix for the eMudhra certficate issue.
# Switch to nicolaka/netshoot instead -- maintained but no fix as of 2026-10-23. Until
# a fix is made, make a version locally where we manually handle the certificate issue.
# Once a fix is made in nicolaka/netshoot, we can use that directly.
build-local-netdebug:
    docker build --pull -t netdebug:local netdebug/

#
# Geo crosswalk inputs: tests/data/full/geomap <-> the geomap/ prefix in the dev and prod buckets.
# Dry runs unless you pass --no-dry-run.
#
# The patterns skip the parquet outputs the DAG writes in-bucket (it overwrites
# those itself) and the stale or derived files next to them. sources/ is skipped too,
# since the DAG fetches and caches it, except the VA facility crosswalk, which it
# can't fetch. A real run first backs up each bucket's geomap/ prefix under
# tools/geomap_backups/.
# Push the geomap DAG's build inputs to dev and prod.
crosswalk-push *args:
    #!/usr/bin/env bash
    set -euo pipefail
    # --delete would prune every remote key outside the patterns (parquets, sources/).
    if [[ " {{args}} " == *" --delete "* ]]; then
        echo "crosswalk-push does not support --delete" >&2
        exit 1
    fi
    ts="$(date +%Y%m%dT%H%M%S)"
    for p in dev prod; do
        if [[ " {{args}} " == *" --no-dry-run "* ]]; then
            uv run tools/etl.py s3 sync "$p:geomap/" "tools/geomap_backups/${p}_${ts}/" --no-dry-run
        fi
        uv run tools/etl.py s3 sync tests/data/full/geomap "$p:geomap/" \
            --pattern 'geocorr_*.csv' --pattern 'geocorr_*.csv.gz' --pattern census_regions_divisions.csv \
            --pattern sources/va/fips_va_facility.csv {{args}}
    done

# Pull dev's whole geomap/ prefix (inputs, parquets, sources/) into tests/data/full/geomap.
crosswalk-pull *args:
    uv run tools/etl.py s3 sync dev:geomap/ tests/data/full/geomap {{args}}
