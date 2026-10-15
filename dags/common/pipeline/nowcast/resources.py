"""Kubernetes pod resources for nowcast containers, from the ``nowcast_pod_resources`` Airflow Variable.

The Variable is a JSON list of rules, for example::

    [
        {"match": {"pipeline": "claims_data", "geo_type": "state"}, "memory": "1536Mi"},
        {"match": {"geo_type": "county"}, "memory": "6Gi", "cpu": "1"}
    ]

A rule applies to a pod when each key in its ``match`` equals the attribute of the pod.
Pods without a matching rule get the default pod size of the Astro deployment.
"""

from kubernetes.utils import parse_quantity

RESOURCES_VARIABLE = "nowcast_pod_resources"
MATCH_KEYS = frozenset({"pipeline", "source", "model", "signal", "geo_type"})
RESOURCE_KEYS = frozenset({"cpu", "memory", "ephemeral-storage"})


def validate_rules(rules) -> list[dict]:
    """Return *rules* if it has the format of the ``nowcast_pod_resources`` Variable, else raise ValueError."""
    if not isinstance(rules, list):
        raise ValueError(f"{RESOURCES_VARIABLE} must be a JSON list of rules, not {type(rules).__name__}")
    for index, rule in enumerate(rules):
        if not isinstance(rule, dict) or not isinstance(rule.get("match"), dict):
            raise ValueError(f"{RESOURCES_VARIABLE}[{index}] must be an object with a 'match' object: {rule!r}")
        unknown_match_keys = set(rule["match"]) - MATCH_KEYS
        if unknown_match_keys:
            raise ValueError(
                f"{RESOURCES_VARIABLE}[{index}] matches on unknown keys {sorted(unknown_match_keys)}; "
                f"use {sorted(MATCH_KEYS)}"
            )
        resources = {key: value for key, value in rule.items() if key != "match"}
        unknown_resource_keys = set(resources) - RESOURCE_KEYS
        if unknown_resource_keys:
            raise ValueError(
                f"{RESOURCES_VARIABLE}[{index}] sets unknown resources {sorted(unknown_resource_keys)}; "
                f"use {sorted(RESOURCE_KEYS)}"
            )
        for key, value in resources.items():
            try:
                parse_quantity(value)
            except ValueError as error:
                raise ValueError(
                    f"{RESOURCES_VARIABLE}[{index}].{key} is not a Kubernetes quantity: {value!r}"
                ) from error
    return rules


def load_rules() -> list[dict]:
    """Read and validate the ``nowcast_pod_resources`` Variable; no Variable means no rules."""
    from airflow.sdk import Variable

    return validate_rules(Variable.get(RESOURCES_VARIABLE, default=[], deserialize_json=True))


def resolve_pod_resources(rules: list[dict], pod: dict[str, str], geo_types: list[str]) -> dict[str, str]:
    """Return the resources of the pod with attributes *pod* that runs *geo_types*.

    For each geo type and resource, the matching rule with the most ``match`` keys
    sets the value; of equally specific rules, the largest value wins.
    The pod gets the largest value over its geo types, so that a rule for one geo
    type is never reduced by a rule for another geo type in the same pod.
    """
    resolved: dict[str, str] = {}
    for geo_type in geo_types:
        attributes = {**pod, "geo_type": geo_type}
        matching = [rule for rule in rules if all(attributes.get(key) == value for key, value in rule["match"].items())]
        for resource in RESOURCE_KEYS:
            candidates = [rule for rule in matching if resource in rule]
            if not candidates:
                continue
            specificity = max(len(rule["match"]) for rule in candidates)
            value = max(
                (rule[resource] for rule in candidates if len(rule["match"]) == specificity),
                key=parse_quantity,
            )
            if resource not in resolved or parse_quantity(value) > parse_quantity(resolved[resource]):
                resolved[resource] = value
    return resolved
