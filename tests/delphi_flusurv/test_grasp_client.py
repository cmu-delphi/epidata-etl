from datetime import date
from unittest import mock

import pytest

import dags.delphi_flusurv.utils.constants as CONST
from dags.delphi_flusurv.utils.grasp_client import (
    GRASP_URL,
    date_to_epiweek,
    delta_epiweeks,
    epiweek_to_time_value,
    fetch_flat_rows,
    fetch_grasp_metadata,
    groupid_to_signal,
    mmwrid_to_epiweek,
    validate_mmwr_table,
)


def _mock_response(json_body, content_type="application/json"):
    resp = mock.MagicMock()
    resp.headers = {"Content-Type": content_type}
    resp.json.return_value = json_body
    resp.raise_for_status.return_value = None
    return resp


@mock.patch("dags.delphi_flusurv.utils.grasp_client.requests.post")
def test_fetch_grasp_metadata_posts_expected_payload(mock_post):
    mock_post.return_value = _mock_response({})

    fetch_grasp_metadata()

    mock_post.assert_called_once()
    called_url = mock_post.call_args.args[0]
    assert called_url == GRASP_URL
    assert "/GRASP/" not in called_url
    assert mock_post.call_args.kwargs["json"] == {"appversion": "Public", "key": "", "injson": []}


@mock.patch("dags.delphi_flusurv.utils.grasp_client.requests.post")
def test_fetch_grasp_metadata_non_json_response_raises(mock_post):
    mock_post.return_value = _mock_response({}, content_type="text/html")

    with pytest.raises(ValueError, match="not JSON"):
        fetch_grasp_metadata()


def test_mmwrid_to_epiweek_reference_point():
    # mmwrid 2179 is documented as epiweek 2003w40, the earliest GRASP data.
    assert mmwrid_to_epiweek(2179) == 200340


def test_mmwrid_to_epiweek_matches_real_example():
    # From delphi-epidata's reference JSON: mmwrid 2493 falls in the 2009-10
    # season (seasonid 49, which starts at mmwrid 2488).
    epiweek = mmwrid_to_epiweek(2493)
    assert 200940 <= epiweek < 201040 or str(epiweek).startswith("2009") or str(epiweek).startswith("2010")


def test_epiweek_to_time_value_is_a_saturday():
    d = epiweek_to_time_value(202001)
    assert d.weekday() == 5  # Saturday


def test_date_to_epiweek_round_trips_with_epiweek_to_time_value():
    epiweek = 202112
    d = epiweek_to_time_value(epiweek)
    assert date_to_epiweek(d) == epiweek


def test_delta_epiweeks_one_week_apart():
    assert delta_epiweeks(202001, 202002) == 1
    assert delta_epiweeks(202002, 202001) == -1
    assert delta_epiweeks(202001, 202001) == 0


def test_delta_epiweeks_matches_time_value_difference():
    # Self-consistency check that doesn't assume how many MMWR weeks fall in
    # any particular calendar year (some years have a 53rd week).
    epiweek_a, epiweek_b = 202001, 202110
    weeks = delta_epiweeks(epiweek_a, epiweek_b)
    days = (epiweek_to_time_value(epiweek_b) - epiweek_to_time_value(epiweek_a)).days
    assert days == weeks * 7


def test_groupid_to_signal_overall():
    assert groupid_to_signal(0, 0, 0, 0) == "rate_overall"


def test_groupid_to_signal_single_axes():
    assert groupid_to_signal(1, 0, 0, 0) == "rate_age_0"
    assert groupid_to_signal(0, 1, 0, 0) == "rate_sex_male"
    assert groupid_to_signal(0, 0, 1, 0) == "rate_race_white"
    assert groupid_to_signal(0, 0, 0, 1) == "rate_flu_a"


def test_groupid_to_signal_matches_expected_groups():
    """Every resolvable signal name should be one this pipeline knows how to store."""
    for age_id in CONST.ID_TO_LABEL_MAP["Age"]:
        assert groupid_to_signal(age_id, 0, 0, 0) in CONST.EXPECTED_GROUPS
    for sex_id in CONST.ID_TO_LABEL_MAP["Sex"]:
        assert groupid_to_signal(0, sex_id, 0, 0) in CONST.EXPECTED_GROUPS
    for race_id in CONST.ID_TO_LABEL_MAP["Race"]:
        assert groupid_to_signal(0, 0, race_id, 0) in CONST.EXPECTED_GROUPS
    for flu_id in CONST.ID_TO_LABEL_MAP["Flutype"]:
        assert groupid_to_signal(0, 0, 0, flu_id) in CONST.EXPECTED_GROUPS


def test_groupid_to_signal_multiple_axes_is_none():
    assert groupid_to_signal(1, 1, 0, 0) is None


def test_groupid_to_signal_retired_ageid_six_is_none():
    assert groupid_to_signal(6, 0, 0, 0) is None


def test_groupid_to_signal_unknown_id_is_none():
    assert groupid_to_signal(9999, 0, 0, 0) is None


METADATA = {
    "loaddatetime": "Aug 26, 2023",
    "catchments": [
        {"networkid": 1, "name": "FluSurv-NET", "area": "Entire Network", "catchmentid": "22"},
        {"networkid": 2, "name": "EIP", "area": "California", "catchmentid": "1"},
        {"networkid": 2, "name": "EIP", "area": "New York - Albany", "catchmentid": "13"},
        {"networkid": 2, "name": "EIP", "area": "Neverland", "catchmentid": "99"},  # unrecognized, should be skipped
    ],
    "seasons": [
        {"seasonid": 49, "label": " 2009-10 ", "endweek": 2544},
    ],
}


def _location_response(rows):
    return {"default_data": rows}


@mock.patch("dags.delphi_flusurv.utils.grasp_client.fetch_grasp_location_data")
def test_fetch_flat_rows_flattens_and_shapes_output(mock_fetch_location):
    def fake_get_location_data(network_id, catchment_id, season_ids):
        if (network_id, catchment_id) == (2, 1):  # CA
            return _location_response(
                [
                    {"mmwrid": 2179, "seasonid": 49, "ageid": 0, "sexid": 0, "raceid": 0, "flutype": 0, "weeklyrate": 4.3},
                    {"mmwrid": 2179, "seasonid": 49, "ageid": 1, "sexid": 0, "raceid": 0, "flutype": 0, "weeklyrate": 1.2},
                ]
            )
        if (network_id, catchment_id) == (2, 13):  # NY_albany
            return _location_response([])
        if (network_id, catchment_id) == (1, 22):  # network_all
            return {"default_data": {"response": "No Data"}}
        raise AssertionError(f"unexpected location request: {network_id}, {catchment_id}")

    mock_fetch_location.side_effect = fake_get_location_data

    rows = list(fetch_flat_rows(METADATA, max_age_weeks=52))

    # "Neverland" is unrecognized and skipped; NY_albany and network_all report
    # no rows for the requested seasons; only CA has data.
    assert len(rows) == 1
    row = rows[0]

    assert row["location"] == "CA"
    assert row["epiweek"] == 200340
    assert row["time_value"] == epiweek_to_time_value(200340).isoformat()
    assert row["season"] == "2009-10"
    assert row["rate_overall"] == 4.3
    assert row["rate_age_0"] == 1.2
    # every declared signal column should be present (None if unset), for a
    # stable CSV header across every yielded row.
    assert set(row.keys()) == set(CONST.CSV_COLUMNS.keys())
    assert row["rate_flu_a"] is None


@mock.patch("dags.delphi_flusurv.utils.grasp_client.fetch_grasp_location_data")
def test_fetch_flat_rows_keeps_first_of_differing_duplicate_rates(mock_fetch_location):
    metadata = {
        "loaddatetime": "Aug 26, 2023",
        "catchments": [{"networkid": 2, "name": "EIP", "area": "California", "catchmentid": "1"}],
        "seasons": [{"seasonid": 49, "label": "2009-10", "endweek": 2544}],
    }
    mock_fetch_location.return_value = _location_response(
        [
            {"mmwrid": 2179, "seasonid": 49, "ageid": 0, "sexid": 0, "raceid": 0, "flutype": 0, "weeklyrate": 4.3},
            {"mmwrid": 2179, "seasonid": 49, "ageid": 0, "sexid": 0, "raceid": 0, "flutype": 0, "weeklyrate": 99.9},
        ]
    )

    rows = list(fetch_flat_rows(metadata, max_age_weeks=52))

    assert len(rows) == 1
    assert rows[0]["rate_overall"] == 4.3


MMWR_TABLE = [
    {"mmwrid": 2493, "weekend": "2009-10-10", "weeknumber": 40, "weekstart": "2009-10-04", "year": 2009, "yearweek": 200940},
    {"mmwrid": 2494, "weekend": "2009-10-17", "weeknumber": 41, "weekstart": "2009-10-11", "year": 2009, "yearweek": 200941},
]


def test_validate_mmwr_table_passes_for_consistent_rows():
    validate_mmwr_table(MMWR_TABLE)  # should not raise


def test_validate_mmwr_table_raises_on_epiweek_mismatch():
    bad_table = [{**MMWR_TABLE[0], "yearweek": 200999}]
    with pytest.raises(ValueError, match="mmwrid_to_epiweek"):
        validate_mmwr_table(bad_table)


def test_validate_mmwr_table_raises_on_weekend_mismatch():
    bad_table = [{**MMWR_TABLE[0], "weekend": "2009-10-11"}]
    with pytest.raises(ValueError, match="epiweek_to_time_value"):
        validate_mmwr_table(bad_table)


def test_fetch_flat_rows_validates_mmwr_table_when_present():
    metadata_with_bad_mmwr = {**METADATA, "mmwr": [{**MMWR_TABLE[0], "yearweek": 200999}]}

    with pytest.raises(ValueError, match="mmwrid_to_epiweek"):
        list(fetch_flat_rows(metadata_with_bad_mmwr, max_age_weeks=52))
