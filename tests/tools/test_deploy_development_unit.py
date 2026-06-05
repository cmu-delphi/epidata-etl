"""Unit tests for the trigger-and-wait orchestration helpers in
tools/deploy_development.py.

These cover the polling / recovery logic that the live-API integration tests
can't drive deterministically: the quiet-window wait loop and its exclusion of
the target DAG, the run-state -> success/failure mapping, the post-deploy
registration gate, and the 409 idempotent-retry recovery.

The module mints a token at import time when ASTRO_API_TOKEN is unset, so we set a
dummy token first to keep these hermetic (no network at import). Every test then
replaces the module-level SESSION with a fake.
"""

import os

# Must precede the import below: a set token sends the module down the bearer
# path instead of POSTing to /auth/token at import.
os.environ.setdefault("ASTRO_API_TOKEN", "unit-test-token")
os.environ.setdefault("DEPLOYMENT_URL", "localhost")

import types

import click
import pytest

import tools.deploy_development as dd


class _Resp:
    def __init__(self, json_data=None, status_code=200):
        self._json = json_data or {}
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise AssertionError(f"unexpected status {self.status_code}")

    def json(self):
        return self._json


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    # The wait loops sleep between polls; make that instant.
    monkeypatch.setattr(dd.time, "sleep", lambda *_: None)


# --- get_in_flight_consumer_dags ------------------------------------------------


def test_get_in_flight_excludes_target_and_dedupes_running_dags(monkeypatch):
    monkeypatch.setattr(dd, "get_current_pipeline_dags", lambda: ["nhsn", "nssp"])
    captured = {}

    def fake_post(url, headers=None, json=None):
        captured["json"] = json
        return _Resp({"dag_runs": [{"dag_id": "nhsn"}, {"dag_id": "nhsn"}]})

    monkeypatch.setattr(dd, "SESSION", types.SimpleNamespace(post=fake_post))

    assert dd.get_in_flight_consumer_dags(exclude_dag_id="nssp") == ["nhsn"]
    # The excluded DAG must not even be queried, and only in-flight states asked for.
    assert captured["json"]["dag_ids"] == ["nhsn"]
    assert captured["json"]["states"] == ["queued", "running"]


def test_get_in_flight_skips_query_when_no_candidates(monkeypatch):
    monkeypatch.setattr(dd, "get_current_pipeline_dags", lambda: ["geomap"])

    def fail_post(*a, **k):
        raise AssertionError("should not query the API when the candidate list is empty")

    monkeypatch.setattr(dd, "SESSION", types.SimpleNamespace(post=fail_post))
    assert dd.get_in_flight_consumer_dags(exclude_dag_id="geomap") == []


# --- wait_for_quiet_window ------------------------------------------------------


def test_wait_for_quiet_window_returns_once_pipelines_drain(monkeypatch):
    polls = iter([["nhsn"], ["nhsn"], []])
    monkeypatch.setattr(dd, "get_in_flight_consumer_dags", lambda exclude_dag_id: next(polls))
    dd.wait_for_quiet_window("geomap", timeout_min=1, interval_sec=0)  # returns without raising


def test_wait_for_quiet_window_times_out_as_failure(monkeypatch):
    monkeypatch.setattr(dd, "get_in_flight_consumer_dags", lambda exclude_dag_id: ["nhsn"])
    with pytest.raises(click.ClickException):
        dd.wait_for_quiet_window("geomap", timeout_min=0, interval_sec=0)


# --- wait_for_run_terminal ------------------------------------------------------


def _session_returning_states(monkeypatch, states):
    it = iter(states)
    monkeypatch.setattr(
        dd,
        "SESSION",
        types.SimpleNamespace(get=lambda url, headers=None: _Resp({"state": next(it)})),
    )


def test_wait_for_run_terminal_true_on_success(monkeypatch):
    _session_returning_states(monkeypatch, ["running", "success"])
    assert dd.wait_for_run_terminal("delphi_migrate", "r1", timeout_min=1, interval_sec=0) is True


def test_wait_for_run_terminal_false_on_failure(monkeypatch):
    _session_returning_states(monkeypatch, ["running", "failed"])
    assert dd.wait_for_run_terminal("delphi_migrate", "r1", timeout_min=1, interval_sec=0) is False


def test_wait_for_run_terminal_false_on_timeout(monkeypatch):
    monkeypatch.setattr(
        dd, "SESSION", types.SimpleNamespace(get=lambda url, headers=None: _Resp({"state": "running"}))
    )
    assert dd.wait_for_run_terminal("delphi_migrate", "r1", timeout_min=0, interval_sec=0) is False


# --- wait_for_dag_registered ----------------------------------------------------


def test_wait_for_dag_registered_returns_when_dag_appears(monkeypatch):
    codes = iter([404, 404, 200])
    monkeypatch.setattr(
        dd, "SESSION", types.SimpleNamespace(get=lambda url, headers=None: _Resp(status_code=next(codes)))
    )
    dd.wait_for_dag_registered("delphi_migrate", timeout_sec=5, interval_sec=0)  # returns


def test_wait_for_dag_registered_times_out(monkeypatch):
    monkeypatch.setattr(
        dd, "SESSION", types.SimpleNamespace(get=lambda url, headers=None: _Resp(status_code=404))
    )
    with pytest.raises(TimeoutError):
        dd.wait_for_dag_registered("delphi_migrate", timeout_sec=0, interval_sec=0)


# --- _trigger_and_wait orchestration -------------------------------------------


def test_trigger_and_wait_runs_quiet_window_immediately_before_trigger(monkeypatch):
    order = []
    monkeypatch.setattr(dd, "wait_for_dag_parsed", lambda *a, **k: order.append("parsed"))
    monkeypatch.setattr(dd, "wait_for_quiet_window", lambda dag_id, **k: order.append("quiet"))

    def fake_post(dag_id, conf, note):
        order.append("trigger")
        return {"dag_run_id": "r1"}

    monkeypatch.setattr(dd, "_post_dag_run", fake_post)
    dd._trigger_and_wait("geomap", None, None, False, False, False, True)  # quiet_window=True, wait=False
    assert order == ["parsed", "quiet", "trigger"]


def test_trigger_and_wait_recovers_existing_run_on_409(monkeypatch):
    monkeypatch.setattr(dd, "wait_for_dag_parsed", lambda *a, **k: None)
    monkeypatch.setattr(dd, "_post_dag_run", lambda *a, **k: None)  # 409 -> None
    seen = {}

    def fake_latest(dag_id):
        seen["latest"] = dag_id
        return {"dag_run_id": "r9"}

    def fake_terminal(dag_id, run_id, **k):
        seen["waited"] = run_id
        return True

    monkeypatch.setattr(dd, "_get_latest_run", fake_latest)
    monkeypatch.setattr(dd, "wait_for_run_terminal", fake_terminal)
    dd._trigger_and_wait("delphi_migrate", None, None, False, False, True, False)  # wait=True
    assert seen == {"latest": "delphi_migrate", "waited": "r9"}


def test_trigger_and_wait_fails_the_deploy_when_run_fails(monkeypatch):
    monkeypatch.setattr(dd, "wait_for_dag_parsed", lambda *a, **k: None)
    monkeypatch.setattr(dd, "_post_dag_run", lambda *a, **k: {"dag_run_id": "r1"})
    monkeypatch.setattr(dd, "wait_for_run_terminal", lambda *a, **k: False)  # run failed
    with pytest.raises(click.ClickException):
        dd._trigger_and_wait("delphi_migrate", None, None, False, False, True, False)
