"""Tests for the nowcast pod resource rules in dags/common/pipeline/nowcast/resources.py."""

import pytest

from dags.common.pipeline.nowcast import resources
from dags.common.pipeline.nowcast.resources import resolve_pod_resources, validate_rules

CLAIMS_POD = {"pipeline": "claims_data", "source": "inpatient_adm", "model": "delphirf", "signal": "sig_a"}


def test_no_rules_gives_the_deployment_default():
    assert resolve_pod_resources([], CLAIMS_POD, ["state"]) == {}


def test_rule_without_match_keys_applies_to_every_pod():
    rules = [{"match": {}, "memory": "768Mi"}]
    assert resolve_pod_resources(rules, CLAIMS_POD, ["nation"]) == {"memory": "768Mi"}


def test_rule_applies_only_when_every_match_key_matches():
    rules = [{"match": {"pipeline": "claims_data", "source": "outpatient_ov"}, "memory": "2Gi"}]
    assert resolve_pod_resources(rules, CLAIMS_POD, ["state"]) == {}


def test_more_specific_rule_wins_even_when_smaller():
    rules = [
        {"match": {"pipeline": "claims_data"}, "memory": "2Gi"},
        {"match": {"pipeline": "claims_data", "source": "inpatient_adm"}, "memory": "1Gi"},
    ]
    assert resolve_pod_resources(rules, CLAIMS_POD, ["state"]) == {"memory": "1Gi"}


def test_equally_specific_rules_take_the_larger_value():
    rules = [
        {"match": {"model": "delphirf"}, "memory": "1536Mi"},
        {"match": {"pipeline": "claims_data"}, "memory": "1Gi"},
    ]
    assert resolve_pod_resources(rules, CLAIMS_POD, ["state"]) == {"memory": "1536Mi"}


def test_each_resource_resolves_separately():
    rules = [
        {"match": {}, "memory": "768Mi", "cpu": "250m"},
        {"match": {"pipeline": "claims_data"}, "memory": "2Gi"},
    ]
    assert resolve_pod_resources(rules, CLAIMS_POD, ["state"]) == {"memory": "2Gi", "cpu": "250m"}


def test_pod_takes_the_largest_value_over_its_geo_types():
    # The nation rule is more specific, but must not reduce the state rule in a shared pod.
    rules = [
        {"match": {"geo_type": "state"}, "memory": "1536Mi"},
        {"match": {"pipeline": "claims_data", "geo_type": "nation"}, "memory": "512Mi"},
    ]
    assert resolve_pod_resources(rules, CLAIMS_POD, ["nation", "state"]) == {"memory": "1536Mi"}
    assert resolve_pod_resources(rules, CLAIMS_POD, ["nation"]) == {"memory": "512Mi"}


def test_quantities_compare_by_value_not_text():
    rules = [{"match": {}, "memory": "900Mi"}, {"match": {}, "memory": "1Gi"}]
    assert resolve_pod_resources(rules, CLAIMS_POD, ["state"]) == {"memory": "1Gi"}


def test_parallel_cores_resolves_like_a_resource():
    rules = [
        {"match": {}, "cpu": "1", "parallel_cores": 2},
        {"match": {"geo_type": "state"}, "cpu": "2", "parallel_cores": 6},
        {"match": {"geo_type": "nation"}, "parallel_cores": 1},
    ]
    assert resolve_pod_resources(rules, CLAIMS_POD, ["nation", "state"]) == {"cpu": "2", "parallel_cores": 6}
    assert resolve_pod_resources(rules, CLAIMS_POD, ["nation"]) == {"cpu": "1", "parallel_cores": 1}


def test_valid_rules_are_returned():
    rules = [
        {
            "match": {"geo_type": "county"},
            "memory": "6Gi",
            "cpu": "1",
            "ephemeral-storage": "2Gi",
            "parallel_cores": 3,
        }
    ]
    assert validate_rules(rules) is rules


@pytest.mark.parametrize(
    ("rules", "message"),
    [
        ({"match": {}}, "must be a JSON list"),
        ([{"memory": "1Gi"}], r"must be an object with a 'match' object"),
        ([{"match": {"geo_level": "county"}, "memory": "1Gi"}], r"unknown keys \['geo_level'\]"),
        ([{"match": {}, "mem": "1Gi"}], r"unknown resources \['mem'\]"),
        ([{"match": {}, "memory": "1.5GB"}], "not a Kubernetes quantity"),
        ([{"match": {}, "parallel_cores": "4"}], "must be a positive integer"),
        ([{"match": {}, "parallel_cores": 0}], "must be a positive integer"),
        ([{"match": {}, "parallel_cores": 1.5}], "must be a positive integer"),
        ([{"match": {}, "parallel_cores": True}], "must be a positive integer"),
    ],
)
def test_invalid_rules_are_rejected(rules, message):
    with pytest.raises(ValueError, match=message):
        validate_rules(rules)


def test_load_rules_reads_and_validates_the_variable(monkeypatch):
    from airflow.sdk import Variable

    stored = {resources.RESOURCES_VARIABLE: [{"match": {"geo_level": "county"}, "memory": "6Gi"}]}
    monkeypatch.setattr(Variable, "get", lambda key, default, deserialize_json: stored.get(key, default))
    with pytest.raises(ValueError, match="unknown keys"):
        resources.load_rules()

    stored.clear()
    assert resources.load_rules() == []
