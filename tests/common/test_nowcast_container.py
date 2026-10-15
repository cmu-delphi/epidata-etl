"""Tests for the Kubernetes branch of run_nowcast_container in dags/common/pipeline/utils/nowcast_container.py."""

from types import SimpleNamespace

import pytest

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


def _run(source=None):
    nowcast_container.run_nowcast_container(
        "claims_data",
        CONFIG,
        "2026-09-09T00:00:00+00:00",
        versioned_schema="claims_data_versioned",
        versioned_table="inpatient_adm",
        preferred_dow="Wed",
        lookback_days=280,
        source=source,
    )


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
