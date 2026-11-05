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
    -v "$SCRIPT_DIR/delphi-api-nowcasters:/app/delphi-api-nowcasters" \
    ${PGHOST:+-e PGHOST="$PGHOST"} \
    ${PGPORT:+-e PGPORT="$PGPORT"} \
    ${PGDATABASE:+-e PGDATABASE="$PGDATABASE"} \
    ${PGUSER:+-e PGUSER="$PGUSER"} \
    ${PGPASSWORD:+-e PGPASSWORD="$PGPASSWORD"} \
    ${NOWCAST_FAST_MODE:+-e NOWCAST_FAST_MODE="$NOWCAST_FAST_MODE"} \
    "${NOWCAST_R_IMAGE:-localhost:5002/nowcast_r:latest}" \
    bash -c 'Rscript -e "renv::install(\"local::/app/delphi-api-nowcasters\", library=\"/usr/local/lib/R/site-library\", prompt=FALSE)" && exec Rscript /app/run_nowcast.R "$@"' bash "$@"
