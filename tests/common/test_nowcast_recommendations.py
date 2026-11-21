"""Tests for the nowcast recommendations in dags/common/pipeline/nowcast/recommendations.py."""

import json
from pathlib import Path

import pytest

from dags.common.pipeline.nowcast.recommendations import (
    RECOMMENDED_TABLE,
    recommended_rows,
    sync_recommendations,
    validate_recommendations,
)
from dags.common.pipeline.nowcast.registry import registry_params

SOURCE = "pytest_nowcast_recommendations"
DELPHIRF = {
    "model": "delphirf",
    "signal": "sig_a",
    "params": {"temporal_resol": "weekly", "lag_pad": 1},
    "geo_groups": [["nation", "state"]],
}
AUTODELPHIRF = {**DELPHIRF, "model": "autodelphirf", "params": {"temporal_resol": "daily", "ref_lag": 28}}
DELPHIRF_ID = "000000000000000d"
AUTODELPHIRF_ID = "000000000000000a"


def test_recommended_rows_without_geo_types_cover_all_geo_types():
    rows = recommended_rows([DELPHIRF, {**AUTODELPHIRF, "recommended": {"default": True}}])
    assert [(row["nowcaster"], row["geo_type"], row["is_default"]) for row in rows] == [("autodelphirf", None, True)]


def test_recommended_rows_have_one_row_per_geo_type():
    rows = recommended_rows([{**DELPHIRF, "recommended": {"geo_types": ["nation", "state"]}}])
    assert [(row["geo_type"], row["is_default"]) for row in rows] == [("nation", False), ("state", False)]


def test_validate_accepts_one_default_per_geo_type():
    validate_recommendations(
        [
            {**AUTODELPHIRF, "recommended": {"default": True}},
            {**DELPHIRF, "recommended": {"default": True, "geo_types": ["state"]}},
        ]
    )


@pytest.mark.parametrize(
    ("configs", "message"),
    [
        (
            [{**AUTODELPHIRF, "recommended": {"default": True}}, {**DELPHIRF, "recommended": {"default": True}}],
            "more than one of the default configs",
        ),
        (
            [
                {**DELPHIRF, "recommended": {}},
                {**DELPHIRF, "params": {"temporal_resol": "weekly", "lag_pad": 2}, "recommended": {}},
            ],
            "more than one of the recommended configs",
        ),
        ([{**DELPHIRF, "recommended": {"geo_types": ["county"]}}], "geo types it does not run"),
        ([{**DELPHIRF, "recommended": {"defualt": True}}], "unknown keys"),
    ],
)
def test_validate_rejects_conflicts(configs, message):
    with pytest.raises(ValueError, match=message):
        validate_recommendations(configs)


def _cleanup(pg_hook):
    pg_hook.run(f"DELETE FROM {RECOMMENDED_TABLE} WHERE source = %s", parameters=(SOURCE,))
    pg_hook.run("DELETE FROM nowcast_registry.model_artifacts WHERE source = %s", parameters=(SOURCE,))


@pytest.fixture
def registry(pg_hook_delphi):
    """Registry rows for DELPHIRF and AUTODELPHIRF of SOURCE."""
    pg_hook_delphi.run(Path("include/sql/nowcasting/init_registry_ddl.sql").read_text())
    _cleanup(pg_hook_delphi)
    for nowcast_config, artifact_id in [(DELPHIRF, DELPHIRF_ID), (AUTODELPHIRF, AUTODELPHIRF_ID)]:
        pg_hook_delphi.run(
            "INSERT INTO nowcast_registry.model_artifacts"
            " (source, signal, nowcaster, artifact_id, train_data_start, train_data_end, data_hash, params, geo_types)"
            " VALUES (%s, %s, %s, %s, '2025-01-01', '2026-04-15', %s, %s::jsonb, ARRAY['nation', 'state'])",
            parameters=(
                SOURCE,
                nowcast_config["signal"],
                nowcast_config["model"],
                artifact_id,
                "a" * 64,
                json.dumps(registry_params(nowcast_config, "Wed", None)),
            ),
        )
    yield pg_hook_delphi
    _cleanup(pg_hook_delphi)


def _recommendations(pg_hook):
    return pg_hook.get_records(
        f"SELECT nowcaster, geo_type, artifact_id, is_default FROM {RECOMMENDED_TABLE}"
        " WHERE source = %s ORDER BY nowcaster, geo_type NULLS FIRST",
        parameters=(SOURCE,),
    )


def test_sync_writes_the_registry_artifact_ids(registry):
    configs = [
        {**AUTODELPHIRF, "recommended": {"default": True}},
        {**DELPHIRF, "recommended": {"geo_types": ["state"]}},
    ]
    sync_recommendations(registry, SOURCE, configs, "Wed", None)
    assert _recommendations(registry) == [
        ("autodelphirf", None, AUTODELPHIRF_ID, True),
        ("delphirf", "state", DELPHIRF_ID, False),
    ]


def test_sync_replaces_previous_recommendations(registry):
    sync_recommendations(registry, SOURCE, [{**AUTODELPHIRF, "recommended": {"default": True}}], "Wed", None)
    sync_recommendations(registry, SOURCE, [{**DELPHIRF, "recommended": {"default": True}}], "Wed", None)
    assert _recommendations(registry) == [("delphirf", None, DELPHIRF_ID, True)]


def test_sync_without_recommended_configs_clears_the_source(registry):
    sync_recommendations(registry, SOURCE, [{**DELPHIRF, "recommended": {"default": True}}], "Wed", None)
    sync_recommendations(registry, SOURCE, [DELPHIRF], "Wed", None)
    assert _recommendations(registry) == []


def test_sync_keeps_previous_recommendations_if_a_config_is_unregistered(registry):
    sync_recommendations(registry, SOURCE, [{**DELPHIRF, "recommended": {"default": True}}], "Wed", None)
    unregistered = {**AUTODELPHIRF, "params": {"temporal_resol": "daily", "ref_lag": 60}, "recommended": {}}
    with pytest.raises(ValueError, match="autodelphirf/sig_a/all geo types"):
        sync_recommendations(registry, SOURCE, [{**DELPHIRF, "recommended": {}}, unregistered], "Wed", None)
    assert _recommendations(registry) == [("delphirf", None, DELPHIRF_ID, True)]


def test_sync_matches_the_training_exclusions(registry):
    exclusions = [{"reason": "x", "start": "2025-01-01", "end": "2025-01-02"}]
    with pytest.raises(ValueError, match="no registry rows"):
        sync_recommendations(registry, SOURCE, [{**DELPHIRF, "recommended": {}}], "Wed", exclusions)
