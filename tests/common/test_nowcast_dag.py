"""Tests for the event selection in dags/common/pipeline/nowcast/dag.py."""

from dags.common.pipeline.nowcast.dag import latest_event_for_source, split_geo_groups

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
