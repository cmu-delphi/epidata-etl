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


# --- Contracts the trigger-and-wait / quiet-window utilities depend on ----------
# These pin the additional Airflow responses introduced with trigger-and-wait:
# the batch dagRuns/list query behind the quiet-window gate, the asset_consumer
# tag filter behind get_current_pipeline_dags, the dagRun-state field behind
# wait_for_run_terminal, the GET-404 behind wait_for_dag_registered, and the
# is_paused PATCH behind set_dag_paused.


def test_dags_tag_filter_returns_only_tagged_dags_with_tag_names(airflow_api):
    """get_current_pipeline_dags filters DAGs by the asset_consumer tag and reads
    each DAG's tags as a list of {"name": ...}. Pin both, server-side filter and
    the tag shape, so a busy cluster's consumer set is enumerated correctly.
    """
    headers, _ = airflow_api
    resp = requests.get(
        f"{BASE}/api/v2/dags",
        headers=headers,
        params={"tags": "asset_consumer", "limit": 200},
        timeout=10,
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert "dags" in body
    for dag in body["dags"]:
        tag_names = {t["name"] for t in dag["tags"]}
        assert "asset_consumer" in tag_names, dag["dag_id"]


def test_batch_dagruns_list_filters_by_dag_ids_and_state(airflow_api):
    """The quiet-window foundation: POST /dags/~/dagRuns/list filters server-side
    by dag_ids + states and returns {"dag_runs": [...]}.

    get_in_flight_consumer_dags relies on this exact shape to answer "which
    consumer pipelines are queued/running right now?" in a single call rather than
    paginating every run in the cluster.
    """
    headers, dag_id = airflow_api
    requested_states = ["queued", "running", "success", "failed"]
    resp = requests.post(
        f"{BASE}/api/v2/dags/~/dagRuns/list",
        headers=headers,
        json={"dag_ids": [dag_id], "states": requested_states},
        timeout=10,
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert "dag_runs" in body
    # Whatever runs come back must honor both filters — that is what lets
    # get_in_flight_consumer_dags trust the result without re-checking client-side.
    for run in body["dag_runs"]:
        assert run["dag_id"] == dag_id
        assert run["state"] in requested_states


def test_unknown_dag_get_returns_404(airflow_api):
    """wait_for_dag_registered treats a 404 on GET /dags/{id} as "not parsed yet"
    and anything else non-transient as a real error, so the 404 contract matters.
    """
    headers, _ = airflow_api
    resp = requests.get(f"{BASE}/api/v2/dags/this_dag_does_not_exist_xyz", headers=headers, timeout=10)
    assert resp.status_code == 404


def test_patch_is_paused_is_supported(airflow_api):
    """set_dag_paused PATCHes is_paused. PATCH it to its *current* value (a no-op that
    leaves the DAG's pause state untouched) and confirm the field round-trips.
    """
    headers, dag_id = airflow_api
    current = _dag_details(headers, dag_id)["is_paused"]
    resp = requests.patch(
        f"{BASE}/api/v2/dags/{dag_id}",
        headers=headers,
        json={"is_paused": current},
        timeout=10,
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["is_paused"] == current


def test_dagrun_detail_exposes_state(airflow_api):
    """wait_for_run_terminal polls GET /dags/{id}/dagRuns/{run_id} and keys on the
    "state" field. Create a run at a far-past logical_date, confirm the field is
    present, then delete it (mirrors the dedup test's create/cleanup discipline).
    """
    headers, dag_id = airflow_api
    created_run_id = None
    try:
        created = _trigger(headers, dag_id, TEST_LOGICAL_DATE)
        assert created.status_code == 200, created.text
        created_run_id = created.json()["dag_run_id"]
        detail = requests.get(
            f"{BASE}/api/v2/dags/{dag_id}/dagRuns/{created_run_id}",
            headers=headers,
            timeout=10,
        )
        assert detail.status_code == 200, detail.text
        assert "state" in detail.json()
    finally:
        if created_run_id is not None:
            requests.delete(
                f"{BASE}/api/v2/dags/{dag_id}/dagRuns/{created_run_id}",
                headers=headers,
                timeout=10,
            )
