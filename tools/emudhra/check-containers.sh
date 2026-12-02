#!/usr/bin/env bash
# Check the running Astro stack for the eMudhra / emSign CA issue.
# Run from the project root with the stack up. Needs emudhra_check.py
# in the same directory.
set -uo pipefail

URL="https://dv-g3b-emudhra.we-have-a-problem.com"
ROOT_FILES='emsign_ecc_root_ca_-_g3|comodo_aaa'
ROOT_SUBJECTS='emSign ECC Root CA - G3|AAA Certificate Services'

section() { printf '\n==== %s\n' "$1"; }

# 1. Airflow image. All Airflow containers share it, so one is enough.
section "Airflow image (dag-processor)"
if af=$(just _cid dag-processor); then
    docker exec -i "$af" python - < emudhra_check.py
    echo "-- system store, affected roots:"
    docker exec "$af" sh -c "ls /etc/ssl/certs | grep -iE '$ROOT_FILES' || echo '  none'"
    echo "-- curl (exit 60 expected):"
    docker exec "$af" sh -c "curl -s -o /dev/null '$URL'; echo \"  exit: \$?\""
    echo "-- pip that new virtual environments get (26.2.2 or later expected):"
    docker exec "$af" sh -c 'python -m venv /tmp/venv-check && /tmp/venv-check/bin/python -m pip --version; rm -rf /tmp/venv-check'
    echo "-- uv (0.13.5 or later expected):"
    docker exec "$af" sh -c 'uv --version 2>/dev/null || echo "  uv not on PATH"'
fi

# 2. Docker-in-Docker sidecar. Its store is used when it pulls over TLS.
section "Docker-in-Docker sidecar (nowcast-docker)"
if dind=$(just _cid nowcast-docker); then
    docker exec "$dind" docker version --format '  server version: {{.Server.Version}}'
    echo "-- system store, affected roots:"
    docker exec "$dind" sh -c "ls /etc/ssl/certs /usr/share/ca-certificates/mozilla 2>/dev/null | grep -iE '$ROOT_FILES' || echo '  none'"
fi

# 3. netdebug (the local netshoot build).
section "netdebug"
if nd=$(just _cid netdebug); then
    docker exec "$nd" sh -c "openssl crl2pkcs7 -nocrl -certfile /etc/ssl/certs/ca-certificates.crt | openssl pkcs7 -print_certs -noout | grep -iE '$ROOT_SUBJECTS' || echo '  none'"
fi

# 4. nowcast R image. It isn't a long-running container, so check the image.
section "nowcast R image"
IMG="localhost:5002/nowcast_r:latest"
if docker image inspect "$IMG" >/dev/null 2>&1; then
    echo "-- system store, affected roots:"
    docker run --rm --entrypoint sh "$IMG" -c "ls /etc/ssl/certs | grep -iE '$ROOT_FILES' || echo '  none'"
    echo "-- R curl test (should be rejected):"
    docker run --rm --entrypoint Rscript "$IMG" -e "tryCatch({curl::curl_fetch_memory('$URL'); cat('  CONNECTED (still trusts the bad chain)\n')}, error = function(e) cat('  rejected:', conditionMessage(e), '\n'))"
else
    echo "  $IMG not found (build-nowcast-image may have skipped the build)"
fi
