from unittest import mock

from dags.common.asset.utils.helper_functions import S3FileMetadata
from dags.common.core.queue_ts import nominal_ts_from_key, queue_ts_from_key
from dags.delphi_vha_respiratory.utils.helper_functions import (
    bundle_event,
    bundle_files_by_time,
    is_csv_response,
    recap_event,
)


def _resp(content_type):
    return mock.Mock(headers={"Content-Type": content_type})


def test_is_csv_response():
    assert is_csv_response(_resp("application/octet-stream"))
    assert is_csv_response(_resp("text/csv"))
    assert not is_csv_response(_resp("text/html"))


def _file(ref: str, stamp: str, pid: str = "vha_respiratory_cases") -> dict:
    return S3FileMetadata.from_s3_filename(f"{pid}/{stamp[:8]}/{ref}_{stamp}.csv.gz").__dict__


def test_key_layout_round_trip():
    """{pipeline_id}/{upload date}/{reference date}_{stamp}: every parser picks its own part."""
    f = _file("20260817", "20260818T051454")
    assert f["pipeline_id"] == "vha_respiratory_cases"
    assert f["source_date"] == "20260818"  # the upload-date folder
    assert f["metadata"] == "20260817"  # the reference date
    # The stamp falls on the folder date, so the version is the full upload stamp.
    assert nominal_ts_from_key(f["filename"]) == "2026-08-18 05:14:54"
    assert queue_ts_from_key(f["filename"]) == "2026-08-18 05:14:54"


def test_bundle_files_by_time():
    close = [_file("20260810", "20260812T010000"), _file("20260811", "20260812T010100")]
    repeat = [_file("20260810", "20260812T010200")]  # same ref date again: its own issue
    late = [_file("20260812", "20260812T090000")]  # past the window: its own issue
    bundles = bundle_files_by_time(close + repeat + late, window_seconds=300)
    assert [(b["window_start_source_date"], b["metadata"]) for b in bundles] == [
        ("20260810", "20260811"),
        ("20260810", "20260810"),
        ("20260812", "20260812"),
    ]
    # A bundle is its latest file's event, anchored on the newest ref date.
    assert bundles[0]["filename"] == close[1]["filename"]
    assert bundle_event(close) == bundles[0]


def test_recap_event():
    files = [_file("20260810", "20260811T010000"), _file("20260812", "20260812T020000")]
    recap = recap_event(files, "20260901T120000", "vha_respiratory_cases")
    assert recap["filename"] == "vha_respiratory_cases/20260901/20260812_20260901T120000.csv.gz"
    assert recap["metadata"] == "20260812"
    assert recap["window_start_source_date"] == "20260810"
    # The recap key versions at its own stamp, after everything it heals.
    assert nominal_ts_from_key(recap["filename"]) == "2026-09-01 12:00:00"
