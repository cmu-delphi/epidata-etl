"""Integration test pinning the Airflow REST behaviors that tools/deploy_development.py relies on.

The CI deploy flow (deploy -> fire DAG-run triggers -> exit) leans on two
specific Airflow responses, both currently asserted only in comments in
`_start_single_run` / `_build_retrying_session`:

  1. Triggering a non-existent DAG returns 404 (so a typo'd dag_id fails fast,
     and 404 is deliberately absent from the retry status_forcelist).
  2. Triggering a second run with the same `logical_date` returns 409 *and*
     creates no new run — which is what makes a urllib3 retry (identical body,
     fixed logical_date) idempotent rather than double-triggering.
  3. Forcing a reparse via `parseDagFile` advances `last_parsed_time` even when
     the DAG code is unchanged — which is what makes `wait_for_dag_parsed`'s
     "poll until it moves forward" gate safe against no-op reparses rather than
     hanging until timeout on every deploy that didn't touch a given DAG.

These are Airflow-version-dependent, so this test exists to fail loudly on the
next Airflow upgrade rather than letting the comments silently rot. It hits the
live local API and skips if it isn't running.
"""

import os
import time
from datetime import datetime

import pytest
import requests

DEPLOYMENT_URL = os.getenv("EPIDATA_ETL_DEVELOPMENT_DEPLOYMENT_URL", "localhost")
PORT = os.getenv("AIRFLOW__API__PORT", "8080")
BASE = f"http://{DEPLOYMENT_URL}:{PORT}"
# A logical_date far outside any real schedule history, to avoid colliding with
# (or polluting) actual DAG runs.
TEST_LOGICAL_DATE = "1999-12-31T23:59:59Z"


@pytest.fixture
def airflow_api():
    """Yield (headers, a real dag_id) against the local Airflow API, or skip.

    Mirrors the local-token path in tools/deploy_development.py: SimpleAuthManager
    in all-admins mode mints a JWT for any creds.
    """
    try:
        token_resp = requests.post(
            f"{BASE}/auth/token",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data={"username": "admin", "password": "admin"},
            timeout=5,
        )
        token_resp.raise_for_status()
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {token_resp.json()['access_token']}",
        }
        dags_resp = requests.get(f"{BASE}/api/v2/dags", headers=headers, params={"limit": 1}, timeout=5)
        dags_resp.raise_for_status()
        dags = dags_resp.json()["dags"]
    except (requests.RequestException, KeyError, ValueError) as e:
        pytest.skip(f"Local Airflow API not reachable at {BASE}: {e}")

    if not dags:
        pytest.skip("No DAGs registered in local Airflow to test against")
    yield headers, dags[0]["dag_id"]


def _trigger(headers, dag_id, logical_date):
    return requests.post(
        f"{BASE}/api/v2/dags/{dag_id}/dagRuns",
        headers=headers,
        json={"logical_date": logical_date},
        timeout=10,
    )


def test_nonexistent_dag_returns_404(airflow_api):
    headers, _ = airflow_api
    resp = _trigger(headers, "this_dag_does_not_exist_xyz", TEST_LOGICAL_DATE)
    assert resp.status_code == 404


def test_duplicate_logical_date_returns_409_without_creating_a_run(airflow_api):
    headers, dag_id = airflow_api
    created_run_id = None
    try:
        first = _trigger(headers, dag_id, TEST_LOGICAL_DATE)
        assert first.status_code == 200, first.text
        created_run_id = first.json()["dag_run_id"]

        second = _trigger(headers, dag_id, TEST_LOGICAL_DATE)
        # The 409 is the logical_date unique-constraint violation. The deploy
        # script keys only on this status code (the body is an opaque DB error).
        assert second.status_code == 409, second.text

        # The dedup is on logical_date, not dag_run_id: confirm the second POST
        # left exactly one run for our logical_date.
        runs = requests.get(
            f"{BASE}/api/v2/dags/{dag_id}/dagRuns",
            headers=headers,
            params={"limit": 20, "order_by": "-run_after"},
            timeout=10,
        ).json()["dag_runs"]
        matching = [r for r in runs if r["logical_date"] == TEST_LOGICAL_DATE]
        assert len(matching) == 1
    finally:
        if created_run_id is not None:
            requests.delete(
                f"{BASE}/api/v2/dags/{dag_id}/dagRuns/{created_run_id}",
                headers=headers,
                timeout=10,
            )


def _dag_details(headers, dag_id):
    resp = requests.get(f"{BASE}/api/v2/dags/{dag_id}", headers=headers, timeout=10)
    resp.raise_for_status()
    return resp.json()


def _parse_api_datetime(timestamp):
    # Mirror tools/deploy_development.py: the API returns a trailing 'Z' that
    # fromisoformat only accepts as an explicit offset.
    return datetime.fromisoformat(timestamp.replace("Z", "+00:00"))


def test_dag_details_expose_fields_wait_for_dag_parsed_depends_on(airflow_api):
    headers, dag_id = airflow_api
    details = _dag_details(headers, dag_id)
    # wait_for_dag_parsed reads file_token (to request the reparse) and
    # last_parsed_time (to detect when it completed).
    assert details.get("file_token")
    assert "last_parsed_time" in details


def test_reparse_bumps_last_parsed_time_even_without_code_changes(airflow_api):
    headers, dag_id = airflow_api
    details = _dag_details(headers, dag_id)
    file_token = details["file_token"]
    before = details["last_parsed_time"]
    before_dt = _parse_api_datetime(before) if before else None

    # No code changes here at all — this is the deploy-didn't-touch-this-DAG case
    # that must still advance last_parsed_time for the gate to clear.
    reparse = requests.put(
        f"{BASE}/api/v2/parseDagFile/{file_token}",
        headers={**headers, "Cache-Control": "no-cache"},
        timeout=10,
    )
    assert reparse.status_code in (200, 201, 204), reparse.text

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        current = _dag_details(headers, dag_id)["last_parsed_time"]
        current_dt = _parse_api_datetime(current) if current else None
        if current_dt is not None and (before_dt is None or current_dt > before_dt):
            break
        time.sleep(2)
    else:
        pytest.fail(f"last_parsed_time did not advance past {before} within 60s (unchanged reparse)")
