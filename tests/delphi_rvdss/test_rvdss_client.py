from unittest import mock

import pendulum

import dags.delphi_rvdss.utils.constants as CONST
from dags.delphi_rvdss.utils.rvdss_client import (
    check_if_rvdss_updated,
    fetch_prod_history,
    get_dashboard_update_date,
    group_rows_by_issue,
    iter_backfill_rows,
    reconstruct_raw_row,
)


def _mock_http_response(text):
    resp = mock.MagicMock()
    resp.text = text
    return resp


@mock.patch("dags.delphi_rvdss.utils.rvdss_client.HttpHook")
def test_get_dashboard_update_date_iso_format(mock_hook_cls):
    mock_hook_cls.return_value.run.return_value = _mock_http_response("2025-02-14 10:28:16")

    result = get_dashboard_update_date("rvdss_default")

    assert result == pendulum.datetime(2025, 2, 14, 10, 28, 16, tz="UTC")


@mock.patch("dags.delphi_rvdss.utils.rvdss_client.HttpHook")
def test_get_dashboard_update_date_us_format(mock_hook_cls):
    mock_hook_cls.return_value.run.return_value = _mock_http_response("2/20/2025 10:28:16")

    result = get_dashboard_update_date("rvdss_default")

    assert result == pendulum.datetime(2025, 2, 20, 10, 28, 16, tz="UTC")


@mock.patch("dags.delphi_rvdss.utils.rvdss_client.HttpHook")
def test_get_dashboard_update_date_unrecognized_format_raises(mock_hook_cls):
    mock_hook_cls.return_value.run.return_value = _mock_http_response("not a date")

    try:
        get_dashboard_update_date("rvdss_default")
        assert False, "expected ValueError"
    except ValueError as e:
        assert "Unrecognized" in str(e)


@mock.patch("dags.delphi_rvdss.utils.rvdss_client.get_s3_latest_file_metadata", return_value=None)
def test_check_if_rvdss_updated_no_s3_files(mock_latest):
    assert check_if_rvdss_updated("aws_default", "bucket", "rvdss", "dashboard") is True


@mock.patch("dags.delphi_rvdss.utils.rvdss_client.get_dashboard_update_date")
@mock.patch("dags.delphi_rvdss.utils.rvdss_client.get_s3_latest_file_metadata")
def test_check_if_rvdss_updated_metadata_not_newer(mock_latest, mock_update_date):
    from dags.common.asset.utils.helper_functions import S3FileMetadata

    s3_file = S3FileMetadata.from_s3_filename("rvdss/20250210/dashboard_20250210T000000.csv.gz")
    mock_latest.return_value = s3_file
    mock_update_date.return_value = pendulum.instance(s3_file.delphi_ts).subtract(hours=1)

    assert check_if_rvdss_updated("aws_default", "bucket", "rvdss", "dashboard") is False


@mock.patch("dags.delphi_rvdss.utils.rvdss_client.get_dashboard_update_date")
@mock.patch("dags.delphi_rvdss.utils.rvdss_client.get_s3_latest_file_metadata")
def test_check_if_rvdss_updated_metadata_newer(mock_latest, mock_update_date):
    from dags.common.asset.utils.helper_functions import S3FileMetadata

    s3_file = S3FileMetadata.from_s3_filename("rvdss/20250210/dashboard_20250210T000000.csv.gz")
    mock_latest.return_value = s3_file
    mock_update_date.return_value = pendulum.instance(s3_file.delphi_ts).add(hours=1)

    assert check_if_rvdss_updated("aws_default", "bucket", "rvdss", "dashboard") is True


# ── production-API backfill reshaping ──────────────────────────────────────


def test_reconstruct_raw_row_province():
    prod_row = {
        "geo_type": "province",
        "geo_value": "on",
        "time_value": 20150905,
        "issue": 20150910,
        "flu_tests": 1382.0,
        "flu_positive_tests": 8.0,
        "hpiv1_positive_tests": 20.0,
        "hpiv_tests": 1082.0,
    }

    raw = reconstruct_raw_row(prod_row)

    assert raw["date"] == "2015-09-05"
    assert raw["ReportingLaboratory"] == "Ontario"
    assert raw["test_flu"] == 1382.0
    assert raw["pos_flu"] == 8.0
    assert raw["pos_hpiv_1"] == 20.0
    assert raw["test_hpiv"] == 1082.0
    # Every raw column should be present (None if the signal wasn't in the row).
    assert set(raw.keys()) == set(CONST.CSV_COLUMNS.keys())


def test_reconstruct_raw_row_nation_and_lab():
    nation_row = {"geo_type": "nation", "geo_value": "ca", "time_value": 20150905, "issue": 20150910}
    assert reconstruct_raw_row(nation_row)["ReportingLaboratory"] == "Canada"

    lab_row = {"geo_type": "lab", "geo_value": "hamilton phl", "time_value": 20150905, "issue": 20150910}
    assert reconstruct_raw_row(lab_row)["ReportingLaboratory"] == "hamilton phl"

    region_row = {"geo_type": "region", "geo_value": "atlantic", "time_value": 20150905, "issue": 20150910}
    assert reconstruct_raw_row(region_row)["ReportingLaboratory"] == "atlantic"


def test_iter_backfill_rows_skips_dual_province_region_duplicates():
    rows = [
        {"geo_type": "province", "geo_value": "on", "time_value": 20150905, "issue": 20150910},
        {"geo_type": "region", "geo_value": "on", "time_value": 20150905, "issue": 20150910},
        {"geo_type": "region", "geo_value": "atlantic", "time_value": 20150905, "issue": 20150910},
    ]

    reshaped = list(iter_backfill_rows(rows))

    # The (region, on) row is dropped -- normalize_table.sql regenerates it
    # from the (province, on) row. The true aggregate region (atlantic) is kept.
    assert len(reshaped) == 2
    assert {r["ReportingLaboratory"] for r in reshaped} == {"Ontario", "atlantic"}


def test_group_rows_by_issue():
    rows = [
        {"issue": 20150910, "geo_value": "on"},
        {"issue": 20150910, "geo_value": "qc"},
        {"issue": 20150917, "geo_value": "on"},
    ]

    groups = group_rows_by_issue(rows)

    assert list(groups.keys()) == [20150910, 20150917]
    assert len(groups[20150910]) == 2
    assert len(groups[20150917]) == 1


@mock.patch("dags.delphi_rvdss.utils.rvdss_client.requests.get")
def test_fetch_prod_history_queries_every_geo_type(mock_get):
    mock_resp = mock.MagicMock()
    mock_resp.json.return_value = {"result": 1, "epidata": [{"geo_type": "nation"}]}
    mock_get.return_value = mock_resp

    rows = fetch_prod_history(201535, 202434)

    assert mock_get.call_count == 4
    queried_geo_types = {call.kwargs["params"]["geo_type"] for call in mock_get.call_args_list}
    assert queried_geo_types == {"nation", "region", "province", "lab"}
    assert len(rows) == 4  # one row returned per geo_type call
