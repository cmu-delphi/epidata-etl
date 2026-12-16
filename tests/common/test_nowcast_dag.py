"""Tests for the event selection and DAG factory in dags/common/pipeline/nowcast/dag.py."""

from unittest.mock import MagicMock

import pytest
from airflow.sdk import Asset

from dags.common.pipeline.nowcast.dag import (
    config_key,
    dequeue_events,
    latest_event_for_source,
    make_nowcast_dag,
    select_configs,
    split_geo_groups,
)
from dags.common.pipeline.utils import nowcast_container

OUTPATIENT_1 = {"report_ts_nominal": "2026-09-30", "source": "outpatient_ov"}
INPATIENT_1 = {"report_ts_nominal": "2026-09-30", "source": "inpatient_adm"}
OUTPATIENT_2 = {"report_ts_nominal": "2026-10-01", "source": "outpatient_ov"}
INPATIENT_2 = {"report_ts_nominal": "2026-10-01", "source": "inpatient_adm"}
NO_SOURCE = {"report_ts_nominal": "2026-10-02"}


def test_single_matching_event():
    assert latest_event_for_source([OUTPATIENT_1], "outpatient_ov") == OUTPATIENT_1


def test_grouped_events_keep_latest_for_source():
    events = [OUTPATIENT_1, INPATIENT_1, OUTPATIENT_2, INPATIENT_2]
    assert latest_event_for_source(events, "outpatient_ov") == OUTPATIENT_2
    assert latest_event_for_source(events, "inpatient_adm") == INPATIENT_2


def test_other_source_only_returns_none():
    assert latest_event_for_source([INPATIENT_1, INPATIENT_2], "outpatient_ov") is None


def test_event_without_source_matches_any_source():
    assert latest_event_for_source([OUTPATIENT_1, NO_SOURCE], "inpatient_adm") == NO_SOURCE


def test_no_configured_source_keeps_latest_event():
    assert latest_event_for_source([OUTPATIENT_1, INPATIENT_2], None) == INPATIENT_2


def test_split_geo_groups_gives_one_config_per_group():
    config = {"model": "delphirf", "signal": "sig", "params": {}, "geo_groups": [["nation", "hhs"], ["state"]]}
    assert split_geo_groups([config]) == [
        {"model": "delphirf", "signal": "sig", "params": {}, "geo_type": ["nation", "hhs"]},
        {"model": "delphirf", "signal": "sig", "params": {}, "geo_type": ["state"]},
    ]


SPLIT_CONFIGS = split_geo_groups(
    [
        {"model": "delphirf", "signal": "sig", "params": {"ref_lag": 182}, "geo_groups": [["nation"], ["state"]]},
        {"model": "delphirf", "signal": "sig", "params": {"ref_lag": 28}, "geo_groups": [["nation"]]},
    ]
)


def test_config_key_is_readable_and_tells_params_apart():
    keys = [config_key(nowcast_config) for nowcast_config in SPLIT_CONFIGS]
    assert keys[0].startswith("delphirf__sig__nation__")
    assert len(set(keys)) == 3


def test_config_key_ignores_params_order():
    config = {"model": "m", "signal": "s", "geo_type": ["state"]}
    assert config_key({**config, "params": {"a": 1, "b": 2}}) == config_key({**config, "params": {"b": 2, "a": 1}})


def test_select_configs_without_keys_runs_all():
    assert select_configs(SPLIT_CONFIGS, None) == SPLIT_CONFIGS


def test_select_configs_runs_only_named_geo_groups():
    assert select_configs(SPLIT_CONFIGS, [config_key(SPLIT_CONFIGS[1])]) == [SPLIT_CONFIGS[1]]


def test_select_configs_ignores_unknown_keys(caplog):
    assert select_configs(SPLIT_CONFIGS, ["gone__sig__nation__00000000", config_key(SPLIT_CONFIGS[2])]) == [
        SPLIT_CONFIGS[2]
    ]
    assert "gone__sig__nation__00000000" in caplog.text


def queue_hook(table_exists: bool = True) -> MagicMock:
    hook = MagicMock()
    hook.get_first.return_value = ("versioning.run_queue" if table_exists else None,)
    return hook


def test_dequeue_deletes_every_event_for_source():
    hook = queue_hook()
    dequeue_events(hook, "claims_data", [OUTPATIENT_1, INPATIENT_1, OUTPATIENT_2], "outpatient_ov")
    assert [call.kwargs["parameters"] for call in hook.run.call_args_list] == [
        ("claims_data_nowcast", "outpatient_ov", "2026-09-30"),
        ("claims_data_nowcast", "outpatient_ov", "2026-10-01"),
    ]


def test_dequeue_skips_other_sources():
    hook = queue_hook()
    dequeue_events(hook, "claims_data", [INPATIENT_1], "outpatient_ov")
    hook.get_first.assert_not_called()
    hook.run.assert_not_called()


def test_dequeue_without_queue_table_does_nothing():
    hook = queue_hook(table_exists=False)
    dequeue_events(hook, "nhsn", [OUTPATIENT_1], None)
    hook.run.assert_not_called()


@pytest.mark.parametrize("fill_methods", [["source", "ave"], None])
def test_run_nowcast_passes_factory_arguments_to_container(monkeypatch, fill_methods):
    calls = []
    monkeypatch.setattr(nowcast_container, "run_nowcast_container", lambda *args, **kwargs: calls.append(kwargs))
    nowcast_config = {"model": "delphirf", "signal": "sig", "params": {}, "geo_groups": [["state"]]}
    nowcast_dag = make_nowcast_dag(
        "fake_pipeline",
        Asset("fake_pipeline_versioned"),
        [nowcast_config],
        versioned_table="main",
        preferred_dow="Wed",
        lookback_days=70,
        fill_methods=fill_methods,
    )
    nowcast_dag.get_task("run_nowcast").python_callable(
        nowcast_config=split_geo_groups([nowcast_config])[0], report_ts_nominal="2026-11-04T00:00:00+00:00"
    )
    assert calls[0]["fill_methods"] == fill_methods
    assert calls[0]["versioned_table"] == "main"


def test_run_nowcast_retries_with_delay_to_wait_for_quota():
    nowcast_config = {"model": "delphirf", "signal": "sig", "params": {}, "geo_groups": [["state"]]}
    nowcast_dag = make_nowcast_dag(
        "fake_pipeline",
        Asset("fake_pipeline_versioned"),
        [nowcast_config],
        versioned_table="main",
        preferred_dow="Wed",
        lookback_days=70,
    )
    run_nowcast = nowcast_dag.get_task("run_nowcast")
    assert run_nowcast.retries > 0
    assert run_nowcast.retry_delay.total_seconds() >= 60
    assert run_nowcast.pool == "nowcast_containers"


def test_sync_recommendations_runs_after_failed_runs():
    nowcast_config = {"model": "delphirf", "signal": "sig", "params": {}, "geo_groups": [["state"]]}
    nowcast_dag = make_nowcast_dag(
        "fake_pipeline",
        Asset("fake_pipeline_versioned"),
        [nowcast_config],
        versioned_table="main",
        preferred_dow="Wed",
        lookback_days=70,
    )
    sync = nowcast_dag.get_task("sync_recommendations")
    assert sync.trigger_rule == "all_done"
    assert sync.upstream_task_ids == {"run_nowcast"}


def test_make_nowcast_dag_rejects_conflicting_recommendations():
    nowcast_config = {"model": "delphirf", "signal": "sig", "params": {}, "geo_groups": [["state"]]}
    recommended = {**nowcast_config, "recommended": {"default": True}}
    with pytest.raises(ValueError, match="Conflicting nowcast recommendations"):
        make_nowcast_dag(
            "fake_pipeline",
            Asset("fake_pipeline_versioned"),
            [recommended, {**recommended, "params": {"lag_pad": 2}}],
            versioned_table="main",
            preferred_dow="Wed",
            lookback_days=70,
        )


def test_resolve_config_gives_run_nowcast_kwargs_for_selected_configs(monkeypatch):
    calls = []
    monkeypatch.setattr(nowcast_container, "run_nowcast_container", lambda *args, **kwargs: calls.append(args))
    monkeypatch.setattr("dags.common.pipeline.utils.helper_functions.print_asset_metadata", lambda *args: None)
    asset = Asset("fake_pipeline_versioned")
    nowcast_config = {"model": "delphirf", "signal": "sig", "params": {}, "geo_groups": [["nation"], ["state"]]}
    nowcast_dag = make_nowcast_dag(
        "fake_pipeline", asset, [nowcast_config], versioned_table="main", preferred_dow="Wed", lookback_days=70
    )
    state_config = split_geo_groups([nowcast_config])[1]
    event = MagicMock(extra={"report_ts_nominal": "2026-11-04", "configs": [config_key(state_config)]})

    run_kwargs = nowcast_dag.get_task("resolve_config").python_callable(triggering_asset_events={asset: [event]})

    assert run_kwargs == [{"nowcast_config": state_config, "report_ts_nominal": "2026-11-04"}]
    nowcast_dag.get_task("run_nowcast").python_callable(**run_kwargs[0])
    assert calls[0][1:3] == (state_config, "2026-11-04")
