"""Tests for the event selection in dags/common/pipeline/nowcast/dag.py."""

from unittest.mock import MagicMock

from dags.common.pipeline.nowcast.dag import dequeue_events, latest_event_for_source, split_geo_groups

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
