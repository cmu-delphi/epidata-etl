from unittest import mock

import pendulum

import dags.delphi_rvdss.utils.constants as CONST
from dags.delphi_rvdss.utils.rvdss_client import (
    check_if_rvdss_updated,
    group_rows_by_issue,
    iter_backfill_rows,
    reconstruct_raw_row,
)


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
        "hpiv_positive_tests": 31.0,
        "hpiv_tests": 1082.0,
    }

    raw = reconstruct_raw_row(prod_row)

    assert raw["date"] == "2015-09-05"
    assert raw["ReportingLaboratory"] == "Ontario"
    assert raw["test_flu"] == 1382.0
    assert raw["pos_flu"] == 8.0
    assert raw["pos_hpiv_1"] == 20.0
    assert raw[CONST.HPIV_TOTAL_RAW] == 31.0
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
