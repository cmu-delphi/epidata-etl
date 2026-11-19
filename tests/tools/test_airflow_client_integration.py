"""Integration tests pinning the Airflow REST behaviors that tools/etlkit/airflow.py relies on.

The CI deploy flow (deploy -> `etl airflow trigger` -> exit) leans on specific
Airflow responses:

  1. Triggering a non-existent DAG returns 404, so a typo'd dag_id fails fast
     (404 is deliberately absent from the retry status_forcelist).
  2. Triggering a second run with the same `logical_date` returns 409 and creates
     no new run. That is what makes a retried POST idempotent.
  3. Forcing a reparse via `parseDagFile` advances `last_parsed_time` even when the
     DAG code is unchanged, so `wait_parsed` doesn't hang on DAGs a deploy didn't touch.

These are Airflow-version-dependent, so the tests exist to fail loudly on the next
Airflow upgrade. They hit the live local API and skip if it isn't running.
"""

import os
import time

import pytest
import requests
from tools.etlkit.airflow import AirflowClient, _parse_api_datetime

# A logical_date far outside any real schedule history, to avoid colliding with
# (or polluting) actual DAG runs.
TEST_LOGICAL_DATE = "1999-12-31T23:59:59Z"
OLDER_LOGICAL_DATE = "1999-12-30T23:59:59Z"


@pytest.fixture
def airflow():
    """Yield (client, a real dag_id) against the local Airflow API, or skip.

    Always local, never from_env(): these tests create and delete runs.
    """
    client = AirflowClient(f"http://localhost:{os.getenv('AIRFLOW__API__PORT', '8080')}")
    try:
        # One plain request, so a missing server skips at once instead of after the client's retries.
        requests.get(f"{client.base_url}/api/v2/version", timeout=5)
        dags = client.request("GET", "/api/v2/dags", params={"limit": 1}, timeout=5).json()["dags"]
    except (requests.RequestException, KeyError, ValueError) as e:
        pytest.skip(f"Local Airflow API not reachable at {client.base_url}: {e}")
    if not dags:
        pytest.skip("No DAGs registered in local Airflow to test against")
    yield client, dags[0]["dag_id"]


def _post(client, dag_id, logical_date):
    return client.request("POST", f"/api/v2/dags/{dag_id}/dagRuns", json={"logical_date": logical_date})


def _delete(client, dag_id, run_id):
    client.request("DELETE", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}")


def test_nonexistent_dag_returns_404(airflow):
    client, _ = airflow
    assert _post(client, "this_dag_does_not_exist_xyz", TEST_LOGICAL_DATE).status_code == 404
    # wait_registered treats a GET 404 as "not parsed yet".
    assert client.request("GET", "/api/v2/dags/this_dag_does_not_exist_xyz").status_code == 404


def test_duplicate_logical_date_returns_409_without_creating_a_run(airflow):
    client, dag_id = airflow
    created_run_id = None
    try:
        first = _post(client, dag_id, TEST_LOGICAL_DATE)
        assert first.status_code == 200, first.text
        created_run_id = first.json()["dag_run_id"]

        second = _post(client, dag_id, TEST_LOGICAL_DATE)
        # The client keys only on this status code (the body is an opaque DB error).
        assert second.status_code == 409, second.text

        runs = client._json(
            "GET", f"/api/v2/dags/{dag_id}/dagRuns", params={"limit": 20, "order_by": "-run_after"}
        )["dag_runs"]
        assert len([r for r in runs if r["logical_date"] == TEST_LOGICAL_DATE]) == 1
    finally:
        if created_run_id is not None:
            _delete(client, dag_id, created_run_id)


def test_trigger_on_conflict(airflow):
    """reuse returns the conflicting run; replace deletes only that run and creates a new one.

    Two runs exist, so picking the newest or the first-listed run fails one of the two cases.
    """
    client, dag_id = airflow
    run_ids = []
    try:
        older = client.trigger(dag_id, logical_date=OLDER_LOGICAL_DATE)
        run_ids.append(older["dag_run_id"])
        newer = client.trigger(dag_id, logical_date=TEST_LOGICAL_DATE)
        run_ids.append(newer["dag_run_id"])

        reused = client.trigger(dag_id, logical_date=OLDER_LOGICAL_DATE, on_conflict="reuse")
        assert reused["dag_run_id"] == older["dag_run_id"]

        replaced = client.trigger(dag_id, logical_date=TEST_LOGICAL_DATE, on_conflict="replace")
        run_ids.append(replaced["dag_run_id"])
        assert client.get_run(dag_id, older["dag_run_id"])["state"]
        assert client.request("GET", f"/api/v2/dags/{dag_id}/dagRuns/{newer['dag_run_id']}").status_code == 404
        assert client.run_for_logical_date(dag_id, TEST_LOGICAL_DATE)["dag_run_id"] == replaced["dag_run_id"]
    finally:
        for run_id in run_ids:
            _delete(client, dag_id, run_id)


def test_dag_details_expose_fields_wait_parsed_depends_on(airflow):
    client, dag_id = airflow
    details = client.get_dag(dag_id)
    assert details.get("file_token")
    assert "last_parsed_time" in details


def test_dag_params_are_keyed_by_name(airflow):
    """`etl airflow trigger` fills conf userid only when the DAG declares a userid param."""
    client, _ = airflow
    if client.request("GET", "/api/v2/dags/clip_versioned_table").status_code == 404:
        pytest.skip("clip_versioned_table is not registered in local Airflow")
    assert "userid" in client.dag_params("clip_versioned_table")


def test_reparse_bumps_last_parsed_time_even_without_code_changes(airflow):
    client, dag_id = airflow
    before = client.get_dag(dag_id)["last_parsed_time"]
    before_dt = _parse_api_datetime(before) if before else None

    client.reparse(dag_id)

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        current = client.get_dag(dag_id)["last_parsed_time"]
        current_dt = _parse_api_datetime(current) if current else None
        if current_dt is not None and (before_dt is None or current_dt > before_dt):
            break
        time.sleep(2)
    else:
        pytest.fail(f"last_parsed_time did not advance past {before} within 60s (unchanged reparse)")


def test_dags_tag_filter_returns_only_tagged_dags_with_tag_names(airflow):
    """consumer_dags relies on the server-side tag filter and the {"name": ...} tag shape."""
    client, _ = airflow
    dags = client._json("GET", "/api/v2/dags", params={"tags": "asset_consumer", "limit": 200})["dags"]
    for dag in dags:
        assert "asset_consumer" in {t["name"] for t in dag["tags"]}, dag["dag_id"]
    assert set(client.consumer_dags()) <= {d["dag_id"] for d in dags}


def test_list_runs_filters_by_dag_ids_and_state(airflow):
    """The quiet-window check trusts the batch endpoint's server-side dag_ids + states filter."""
    client, dag_id = airflow
    states = ["queued", "running", "success", "failed"]
    for run in client.list_runs(states=states, dag_ids=[dag_id]):
        assert run["dag_id"] == dag_id
        assert run["state"] in states
    for run in client.list_runs(states=["success"], limit=5):
        assert run["state"] == "success"


def test_patch_is_paused_is_supported(airflow):
    """unpause PATCHes is_paused. PATCH it to its current value (a no-op) and check it round-trips."""
    client, dag_id = airflow
    current = client.get_dag(dag_id)["is_paused"]
    resp = client.request("PATCH", f"/api/v2/dags/{dag_id}", json={"is_paused": current})
    assert resp.status_code == 200, resp.text
    assert resp.json()["is_paused"] == current
