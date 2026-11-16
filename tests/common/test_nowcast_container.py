"""Tests for run_nowcast_container in dags/common/pipeline/utils/nowcast_container.py."""

import sys
from types import SimpleNamespace

import pytest
from airflow.sdk.exceptions import AirflowFailException
from kubernetes.client.exceptions import ApiException

import dags.common.core.constants as GLOBAL_CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.utils import nowcast_container

CONFIG = {"model": "delphirf", "signal": "sig_a", "params": {"lag_pad": 1}, "geo_type": ["nation", "state"]}


@pytest.fixture
def launched_pods(monkeypatch):
    """Run the Kubernetes branch with a stub operator; returns the keyword arguments of each operator."""
    pods = []

    class StubPodOperator:
        def __init__(self, **kwargs):
            pods.append(kwargs)

        def execute(self, context):
            pass

    monkeypatch.setattr(GLOBAL_CONST, "RUNTIME_ENVIRONMENT", "development")
    monkeypatch.setattr(nowcast_container, "KubernetesPodOperator", StubPodOperator)
    monkeypatch.setattr(
        PostgresHookDelphi,
        "get_connection",
        lambda self, conn_id: SimpleNamespace(host="db", port=5432, schema="data_ops", login="user", password="pw"),
    )
    return pods


def _run(source=None, fill_methods=None):
    nowcast_container.run_nowcast_container(
        "claims_data",
        CONFIG,
        "2026-09-09T00:00:00+00:00",
        versioned_schema="claims_data_versioned",
        versioned_table="inpatient_adm",
        preferred_dow="Wed",
        lookback_days=280,
        source=source,
        fill_methods=fill_methods,
    )


def _api_error(status, body):
    error = ApiException(status=status, reason="Forbidden")
    error.body = body
    return error


QUOTA_BODY = (
    '{"kind":"Status","status":"Failure","message":"pods \\"nowcast-x\\" is forbidden: exceeded quota: '
    'physical-flux-5443-default, requested: cpu=4, used: cpu=16, limited: cpu=16","reason":"Forbidden","code":403}'
)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (_api_error(403, QUOTA_BODY), True),
        (_api_error(403, '{"message":"pods is forbidden: violates PodSecurity"}'), False),
        (_api_error(500, QUOTA_BODY), False),
        (RuntimeError("exceeded quota"), False),
    ],
)
def test_is_quota_rejection(error, expected):
    assert nowcast_container.is_quota_rejection(error) is expected


def _failing_pod_operator(error):
    class FailingPodOperator:
        def __init__(self, **kwargs):
            pass

        def execute(self, context):
            raise error

    return FailingPodOperator


def test_quota_rejection_stays_retryable(launched_pods, monkeypatch):
    monkeypatch.setattr(nowcast_container, "load_rules", lambda: [])
    quota_error = _api_error(403, QUOTA_BODY)
    monkeypatch.setattr(nowcast_container, "KubernetesPodOperator", _failing_pod_operator(quota_error))
    with pytest.raises(ApiException) as raised:
        _run()
    assert raised.value is quota_error


def test_other_pod_failures_do_not_retry(launched_pods, monkeypatch):
    monkeypatch.setattr(nowcast_container, "load_rules", lambda: [])
    pod_error = RuntimeError("Pod returned a failure: OOMKilled")
    monkeypatch.setattr(nowcast_container, "KubernetesPodOperator", _failing_pod_operator(pod_error))
    with pytest.raises(AirflowFailException) as raised:
        _run()
    assert raised.value.__cause__ is pod_error


def test_pod_spec_is_not_put_in_the_failure_message(launched_pods, monkeypatch):
    monkeypatch.setattr(nowcast_container, "load_rules", lambda: [])
    _run()
    assert launched_pods[0]["log_pod_spec_on_failure"] is False


def test_killing_the_task_deletes_the_pod(launched_pods, monkeypatch):
    deleted = []

    class KillablePodOperator:
        def __init__(self, **kwargs):
            pass

        def execute(self, context):
            context["task"].on_kill()

        def on_kill(self):
            deleted.append(True)

    monkeypatch.setattr(nowcast_container, "load_rules", lambda: [])
    monkeypatch.setattr(nowcast_container, "KubernetesPodOperator", KillablePodOperator)
    outer_task = SimpleNamespace(on_kill=lambda: None)
    nowcast_container.run_nowcast_container(
        "claims_data",
        CONFIG,
        "2026-09-09T00:00:00+00:00",
        versioned_schema="claims_data_versioned",
        versioned_table="inpatient_adm",
        preferred_dow="Wed",
        lookback_days=280,
        context={"task": outer_task},
    )
    assert deleted == [True]


def test_matching_rule_sets_requests_and_limits(launched_pods, monkeypatch):
    monkeypatch.setattr(
        nowcast_container,
        "load_rules",
        lambda: [{"match": {"source": "inpatient_adm", "geo_type": "state"}, "memory": "1536Mi"}],
    )
    _run(source="inpatient_adm")
    container_resources = launched_pods[0]["container_resources"]
    assert container_resources.requests == {"memory": "1536Mi"}
    assert container_resources.limits == {"memory": "1536Mi"}
    assert launched_pods[0]["arguments"][launched_pods[0]["arguments"].index("--geo-type") + 1] == "nation,state"


def test_source_defaults_to_the_pipeline_for_matching(launched_pods, monkeypatch):
    monkeypatch.setattr(nowcast_container, "load_rules", lambda: [{"match": {"source": "claims_data"}, "cpu": "1"}])
    _run()
    assert launched_pods[0]["container_resources"].limits == {"cpu": "1"}


def test_no_matching_rule_keeps_the_deployment_default(launched_pods, monkeypatch):
    monkeypatch.setattr(nowcast_container, "load_rules", lambda: [{"match": {"geo_type": "county"}, "memory": "6Gi"}])
    _run()
    assert launched_pods[0]["container_resources"] is None
    assert "NOWCAST_PARALLEL_CORES" not in launched_pods[0]["env_vars"]


def test_parallel_cores_sets_the_env_var_and_not_a_resource(launched_pods, monkeypatch):
    monkeypatch.setattr(nowcast_container, "load_rules", lambda: [{"match": {}, "cpu": "2", "parallel_cores": 4}])
    _run()
    assert launched_pods[0]["container_resources"].limits == {"cpu": "2"}
    assert launched_pods[0]["env_vars"]["NOWCAST_PARALLEL_CORES"] == "4"
    assert launched_pods[0]["env_vars"]["PGHOST"] == "db"


def test_local_container_gets_parallel_cores(launched_pods, monkeypatch):
    runs = []

    class StubContainer:
        def wait(self):
            return {"StatusCode": 0}

        def logs(self):
            return b""

        def remove(self):
            pass

    class StubClient:
        images = SimpleNamespace(pull=lambda image: None)
        containers = SimpleNamespace(run=lambda **kwargs: runs.append(kwargs) or StubContainer())

    monkeypatch.setattr(GLOBAL_CONST, "RUNTIME_ENVIRONMENT", "local")
    monkeypatch.setitem(sys.modules, "docker", SimpleNamespace(from_env=StubClient))
    monkeypatch.setattr(nowcast_container, "load_rules", lambda: [{"match": {}, "parallel_cores": 3}])
    _run()
    assert runs[0]["environment"]["NOWCAST_PARALLEL_CORES"] == "3"
    assert not launched_pods


def test_fill_methods_pass_to_the_r_script_only_when_set(launched_pods, monkeypatch):
    monkeypatch.setattr(nowcast_container, "load_rules", lambda: [])
    _run()
    _run(fill_methods=["source", "ave"])
    assert "--fill-methods" not in launched_pods[0]["arguments"]
    arguments = launched_pods[1]["arguments"]
    assert arguments[arguments.index("--fill-methods") + 1] == "source,ave"
