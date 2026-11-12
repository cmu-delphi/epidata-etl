"""Tests for the nowcast registry lookups and deletes in dags/common/pipeline/nowcast/registry.py."""

import importlib
import json
import re
from pathlib import Path

import pytest

from dags.common.pipeline.nowcast.dag import config_key, split_geo_groups
from dags.common.pipeline.nowcast.registry import (
    DEFAULT_PROBS,
    drop_nowcasts,
    missing_report_dates,
    registry_params,
    resolve_artifact_id,
)

PIPELINE_ID = "pytest_nowcast_registry"
PREDICTIONS_SCHEMA = f"{PIPELINE_ID}_nowcasts"
ARTIFACT_ID = "0123456789abcdef"
PREDICTION_TABLE = f"{PREDICTIONS_SCHEMA}.delphirf_{ARTIFACT_ID}"
EXCLUSIONS = [{"reason": "shutdown", "start": "2025-09-27", "end": "2025-11-13", "geo_type": None, "geo_values": None}]
CONFIG = {
    "model": "delphirf",
    "signal": "sig_a",
    "params": {"temporal_resol": ["weekly"], "lag_pad": 1, "exogenous_signals": ["sig_b"]},
    "geo_groups": [["nation", "state"]],
}
SPLIT_CONFIG = {**CONFIG, "geo_groups": [["nation"], ["state"]]}
CONFIG_KEY = config_key(split_geo_groups([CONFIG])[0])


def test_registry_params_matches_run_nowcast_r_serialization():
    assert registry_params(CONFIG, "Wed", EXCLUSIONS) == {
        "probs": DEFAULT_PROBS,
        "preferred_dow": 3,
        "temporal_resol": "weekly",
        "lag_pad": 1,
        "exogenous_signals": ["sig_b"],
        "exclusions": [
            {"reason": "shutdown", "start": "2025-09-27", "end": "2025-11-13", "geo_type": {}, "geo_values": {}}
        ],
    }


def test_registry_params_without_exclusions():
    assert registry_params(CONFIG, "Sun", None)["exclusions"] == []
    assert registry_params(CONFIG, "Sun", None)["preferred_dow"] == 0


# Params of an NSSP evaluation config, and the registry params JSON that run_nowcast.R wrote for it.
WEEKDAY_CONFIG = {
    "model": "autodelphirf",
    "signal": "sig_a",
    "params": {"temporal_resol": "daily", "ref_lag": 28, "weekday_groups": {"wed": ["Wed"], "fri": ["Fri"]}},
}
WEEKDAY_REGISTRY_JSON = (
    '{"probs": [0.05, 0.1, 0.2, 0.5, 0.8, 0.9, 0.95], "ref_lag": 28, "exclusions": [], "preferred_dow": 3,'
    ' "temporal_resol": "daily", "weekday_groups": {"fri": "Fri", "wed": "Wed"}}'
)


def test_registry_params_simplifies_nested_vectors():
    assert registry_params(WEEKDAY_CONFIG, "Wed", None)["weekday_groups"] == {"wed": "Wed", "fri": "Fri"}


def _pipeline_nowcast_constants() -> dict[str, object]:
    """Return the nowcast configs and training exclusions of all pipelines, by ``module.name``."""
    constants = {}
    for path in sorted(Path("dags").glob("delphi_*/utils/*.py")):
        module_name = ".".join(path.with_suffix("").parts)
        if not re.search(r"NOWCAST_CONFIGS|EVAL_CONFIGS|TRAINING_EXCLUSIONS", path.read_text()):
            continue
        module = importlib.import_module(module_name)
        for name, value in vars(module).items():
            if re.fullmatch(r"\w*NOWCAST_CONFIGS|EVAL_CONFIGS|TRAINING_EXCLUSIONS", name):
                constants[f"{module_name}.{name}"] = value
    return constants


def test_nowcast_configs_and_exclusions_are_ascii():
    """Non-ASCII params make the artifact ID depend on the string encoding of R (see nowcast/AGENTS.md)."""
    constants = _pipeline_nowcast_constants()
    assert constants
    non_ascii = [name for name, value in constants.items() if not json.dumps(value, ensure_ascii=False).isascii()]
    assert non_ascii == []


def test_resolve_artifact_id_matches_the_run_nowcast_r_registry_row(pg_hook_delphi):
    pg_hook_delphi.run(Path("include/sql/nowcasting/init_registry_ddl.sql").read_text())
    _cleanup(pg_hook_delphi)
    pg_hook_delphi.run(
        "INSERT INTO nowcast_registry.model_artifacts"
        " (source, signal, nowcaster, artifact_id, train_data_start, train_data_end, data_hash, params, geo_types)"
        " VALUES (%s, 'sig_a', 'autodelphirf', %s, '2025-01-01', '2026-04-15', %s, %s::jsonb, ARRAY['state'])",
        parameters=(PIPELINE_ID, ARTIFACT_ID, "d" * 64, WEEKDAY_REGISTRY_JSON),
    )
    try:
        assert resolve_artifact_id(pg_hook_delphi, WEEKDAY_CONFIG, "Wed", PIPELINE_ID, None) == ARTIFACT_ID
        assert resolve_artifact_id(pg_hook_delphi, WEEKDAY_CONFIG, "Sat", PIPELINE_ID, None) is None
    finally:
        _cleanup(pg_hook_delphi)


def test_resolve_artifact_id_rejects_two_artifact_ids_for_one_config(pg_hook_delphi):
    pg_hook_delphi.run(Path("include/sql/nowcasting/init_registry_ddl.sql").read_text())
    _cleanup(pg_hook_delphi)
    for artifact_id, data_hash in [(ARTIFACT_ID, "d"), ("fedcba9876543210", "e")]:
        pg_hook_delphi.run(
            "INSERT INTO nowcast_registry.model_artifacts"
            " (source, signal, nowcaster, artifact_id, train_data_start, train_data_end, data_hash, params, geo_types)"
            " VALUES (%s, 'sig_a', 'autodelphirf', %s, '2025-01-01', '2026-04-15', %s, %s::jsonb, ARRAY['state'])",
            parameters=(PIPELINE_ID, artifact_id, data_hash * 64, WEEKDAY_REGISTRY_JSON),
        )
    try:
        with pytest.raises(ValueError, match="more than one artifact ID"):
            resolve_artifact_id(pg_hook_delphi, WEEKDAY_CONFIG, "Wed", PIPELINE_ID, None)
    finally:
        _cleanup(pg_hook_delphi)


def test_resolve_artifact_id_matches_the_training_exclusions(pg_hook_delphi):
    pg_hook_delphi.run(Path("include/sql/nowcasting/init_registry_ddl.sql").read_text())
    _cleanup(pg_hook_delphi)
    excluded_id = "fedcba9876543210"
    for artifact_id, exclusions in [(ARTIFACT_ID, None), (excluded_id, EXCLUSIONS)]:
        pg_hook_delphi.run(
            "INSERT INTO nowcast_registry.model_artifacts"
            " (source, signal, nowcaster, artifact_id, train_data_start, train_data_end, data_hash, params, geo_types)"
            " VALUES (%s, 'sig_a', 'delphirf', %s, '2025-01-01', '2026-04-15', %s, %s::jsonb, ARRAY['state'])",
            parameters=(
                PIPELINE_ID,
                artifact_id,
                artifact_id * 4,
                json.dumps(registry_params(CONFIG, "Wed", exclusions)),
            ),
        )
    try:
        assert resolve_artifact_id(pg_hook_delphi, CONFIG, "Wed", PIPELINE_ID, None) == ARTIFACT_ID
        assert resolve_artifact_id(pg_hook_delphi, CONFIG, "Wed", PIPELINE_ID, EXCLUSIONS) == excluded_id
    finally:
        _cleanup(pg_hook_delphi)


def _cleanup(pg_hook):
    pg_hook.run(f"DROP SCHEMA IF EXISTS {PREDICTIONS_SCHEMA} CASCADE")
    pg_hook.run("DELETE FROM nowcast_registry.model_artifacts WHERE source = %s", parameters=(PIPELINE_ID,))


@pytest.fixture
def registry(pg_hook_delphi):
    """Registry rows for CONFIG at two dates and one shared run, with a prediction table."""
    pg_hook_delphi.run(Path("include/sql/nowcasting/init_registry_ddl.sql").read_text())
    _cleanup(pg_hook_delphi)
    params_json = json.dumps(registry_params(CONFIG, "Wed", EXCLUSIONS))
    run_ids = {}
    for train_data_end, data_hash in [("2026-04-15", "a"), ("2026-04-22", "b"), ("2026-04-29", "c")]:
        run_ids[train_data_end] = pg_hook_delphi.get_first(
            "INSERT INTO nowcast_registry.model_artifacts"
            " (source, signal, nowcaster, artifact_id, train_data_start, train_data_end, data_hash, params, geo_types,"
            " finished_at)"
            " VALUES (%s, 'sig_a', 'delphirf', %s, '2025-01-01', %s, %s, %s::jsonb, ARRAY['nation', 'state'], now())"
            " RETURNING run_id",
            parameters=(PIPELINE_ID, ARTIFACT_ID, train_data_end, data_hash * 64, params_json),
        )[0]
    pg_hook_delphi.run(f"CREATE SCHEMA {PREDICTIONS_SCHEMA}")
    pg_hook_delphi.run(f"CREATE TABLE {PREDICTION_TABLE} (run_id BIGINT, report_time DATE)")
    # Identical training data at 2026-05-06 reuses the 2026-04-29 registry row.
    for report_time, run_date in [
        ("2026-04-15", "2026-04-15"),
        ("2026-04-29", "2026-04-29"),
        ("2026-05-06", "2026-04-29"),
    ]:
        pg_hook_delphi.run(
            f"INSERT INTO {PREDICTION_TABLE} VALUES (%s, %s)", parameters=(run_ids[run_date], report_time)
        )
    yield pg_hook_delphi
    _cleanup(pg_hook_delphi)


def _registry_dates(pg_hook):
    rows = pg_hook.get_records(
        "SELECT train_data_end::text FROM nowcast_registry.model_artifacts WHERE source = %s ORDER BY 1",
        parameters=(PIPELINE_ID,),
    )
    return [row[0] for row in rows]


def _prediction_dates(pg_hook):
    return [row[0] for row in pg_hook.get_records(f"SELECT report_time::text FROM {PREDICTION_TABLE} ORDER BY 1")]


def test_missing_report_dates_uses_finished_registry_rows(registry):
    report_dates = ["2026-04-15 00:00:00", "2026-04-22 00:00:00", "2026-05-06 00:00:00"]
    assert missing_report_dates(registry, report_dates, {PIPELINE_ID: [CONFIG]}, "Wed", EXCLUSIONS) == {
        PIPELINE_ID: {"2026-05-06 00:00:00": [CONFIG_KEY]}
    }


def test_missing_report_dates_reruns_unfinished_registry_rows(registry):
    registry.run(
        "UPDATE nowcast_registry.model_artifacts SET finished_at = NULL"
        " WHERE source = %s AND train_data_end = '2026-04-22'",
        parameters=(PIPELINE_ID,),
    )
    report_dates = ["2026-04-15 00:00:00", "2026-04-22 00:00:00"]
    assert missing_report_dates(registry, report_dates, {PIPELINE_ID: [CONFIG]}, "Wed", EXCLUSIONS) == {
        PIPELINE_ID: {"2026-04-22 00:00:00": [CONFIG_KEY]}
    }


def test_missing_report_dates_is_per_source(registry):
    report_dates = ["2026-04-15 00:00:00", "2026-05-06 00:00:00"]
    assert missing_report_dates(
        registry, report_dates, {PIPELINE_ID: [CONFIG], "other_source": [CONFIG]}, "Wed", EXCLUSIONS
    ) == {
        PIPELINE_ID: {"2026-05-06 00:00:00": [CONFIG_KEY]},
        "other_source": {report_date: [CONFIG_KEY] for report_date in report_dates},
    }


def test_missing_report_dates_treats_other_exclusions_as_a_new_artifact(registry):
    report_dates = ["2026-04-15 00:00:00"]
    assert missing_report_dates(registry, report_dates, {PIPELINE_ID: [CONFIG]}, "Wed", None) == {
        PIPELINE_ID: {"2026-04-15 00:00:00": [CONFIG_KEY]}
    }


def test_missing_report_dates_names_only_unfinished_geo_groups(registry):
    params_json = json.dumps(registry_params(SPLIT_CONFIG, "Wed", EXCLUSIONS))
    registry.run(
        "INSERT INTO nowcast_registry.model_artifacts"
        " (source, signal, nowcaster, artifact_id, train_data_start, train_data_end, data_hash, params, geo_types,"
        " finished_at)"
        " VALUES (%s, 'sig_a', 'delphirf', %s, '2025-01-01', '2026-05-06', %s, %s::jsonb, ARRAY['nation'], now())",
        parameters=(PIPELINE_ID, ARTIFACT_ID, "d" * 64, params_json),
    )
    nation_key, state_key = (config_key(split_config) for split_config in split_geo_groups([SPLIT_CONFIG]))
    report_dates = ["2026-04-29 00:00:00", "2026-05-06 00:00:00"]
    assert missing_report_dates(registry, report_dates, {PIPELINE_ID: [SPLIT_CONFIG]}, "Wed", EXCLUSIONS) == {
        PIPELINE_ID: {"2026-04-29 00:00:00": [nation_key, state_key], "2026-05-06 00:00:00": [state_key]}
    }
    assert missing_report_dates(
        registry, report_dates[1:], {PIPELINE_ID: [{**CONFIG, "geo_groups": [["nation"]]}]}, "Wed", EXCLUSIONS
    ) == {PIPELINE_ID: {}}


def test_missing_report_dates_names_only_unfinished_configs(registry):
    other_params = {**CONFIG, "params": {**CONFIG["params"], "lag_pad": 2}}
    report_dates = ["2026-04-15 00:00:00"]
    assert missing_report_dates(
        registry, report_dates, {PIPELINE_ID: [CONFIG, other_params]}, "Wed", EXCLUSIONS
    ) == {PIPELINE_ID: {"2026-04-15 00:00:00": [config_key(split_geo_groups([other_params])[0])]}}


def test_drop_nowcasts_dry_run_changes_nothing(registry):
    counts = drop_nowcasts(registry, PIPELINE_ID, ARTIFACT_ID, "2026-04-15", "2026-04-29", dry_run=True)
    assert counts == {"predictions": 2, "registry": 2}
    assert _registry_dates(registry) == ["2026-04-15", "2026-04-22", "2026-04-29"]
    assert _prediction_dates(registry) == ["2026-04-15", "2026-04-29", "2026-05-06"]


def test_drop_nowcasts_keeps_registry_rows_still_referenced(registry):
    counts = drop_nowcasts(registry, PIPELINE_ID, ARTIFACT_ID, "2026-04-15", "2026-04-29", dry_run=False)
    assert counts == {"predictions": 2, "registry": 2}
    assert _registry_dates(registry) == ["2026-04-29"]
    assert _prediction_dates(registry) == ["2026-05-06"]


def test_drop_nowcasts_then_dates_are_missing(registry):
    drop_nowcasts(registry, PIPELINE_ID, ARTIFACT_ID, "2026-04-15", "2026-04-15", dry_run=False)
    report_dates = ["2026-04-15 00:00:00", "2026-04-22 00:00:00"]
    assert missing_report_dates(registry, report_dates, {PIPELINE_ID: [CONFIG]}, "Wed", EXCLUSIONS) == {
        PIPELINE_ID: {"2026-04-15 00:00:00": [CONFIG_KEY]}
    }


def test_drop_nowcasts_unknown_artifact(registry):
    with pytest.raises(ValueError, match="No registry rows"):
        drop_nowcasts(registry, "other_source", ARTIFACT_ID, "2026-04-15", "2026-04-15", dry_run=True)


def test_drop_nowcasts_rejects_ambiguous_prediction_table(registry):
    other_schema = "pytest_nowcast_registry_other_nowcasts"
    registry.run(f"CREATE SCHEMA {other_schema}")
    try:
        registry.run(f"CREATE TABLE {other_schema}.delphirf_{ARTIFACT_ID} (run_id BIGINT, report_time DATE)")
        with pytest.raises(ValueError, match="more than one nowcasts schema"):
            drop_nowcasts(registry, PIPELINE_ID, ARTIFACT_ID, "2026-04-15", "2026-04-15", dry_run=True)
    finally:
        registry.run(f"DROP SCHEMA {other_schema} CASCADE")
