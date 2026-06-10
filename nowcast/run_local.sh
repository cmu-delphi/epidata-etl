#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

DOCKER_NETWORK="${NOWCAST_DOCKER_NETWORK:-$(docker network ls --format '{{.Name}}' | grep 'delphi-etl' | head -1)}"

if [ -z "$DOCKER_NETWORK" ]; then
    echo "Could not detect Docker network. Set NOWCAST_DOCKER_NETWORK or run 'astro dev start' first." >&2
    exit 1
fi

docker run --rm \
    --network "$DOCKER_NETWORK" \
    -v "$SCRIPT_DIR/run_nowcast.R:/app/run_nowcast.R" \
    ${PGHOST:+-e PGHOST="$PGHOST"} \
    ${PGPORT:+-e PGPORT="$PGPORT"} \
    ${PGDATABASE:+-e PGDATABASE="$PGDATABASE"} \
    ${PGUSER:+-e PGUSER="$PGUSER"} \
    ${PGPASSWORD:+-e PGPASSWORD="$PGPASSWORD"} \
    ${REPORT_DATE:+-e REPORT_DATE="$REPORT_DATE"} \
    ${SIGNAL:+-e SIGNAL="$SIGNAL"} \
    ${NOWCAST_SCHEMA:+-e NOWCAST_SCHEMA="$NOWCAST_SCHEMA"} \
    ${NOWCAST_TABLE:+-e NOWCAST_TABLE="$NOWCAST_TABLE"} \
    "${NOWCAST_R_IMAGE:-nowcast_r:latest}" \
    Rscript /app/run_nowcast.R
