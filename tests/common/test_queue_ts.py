import pendulum
import pytest

from dags.common.core.queue_ts import nominal_ts_from_key, queue_ts_from_key
from dags.delphi_claims_data.utils.claims_utils import ClaimsFTPMetadata


def test_s3_key_timestamp():
    assert queue_ts_from_key("nhsn/20260918/main_20260918T140322.parquet") == "2026-09-18 14:03:22"


def test_claims_source_timestamp_key_is_utc_to_the_minute():
    m = ClaimsFTPMetadata(
        source="outpatient_ov", date=pendulum.datetime(2021, 11, 1, 9, 30, tz="America/Chicago"), filenames=["x"]
    )
    assert m.source_timestamp_key == "outpatient_ov__2021_11_01t14_30"
    assert queue_ts_from_key(m.source_timestamp_key) == "2021-11-01 14:30:00"


@pytest.mark.parametrize(
    "key, expected",
    [
        # Legacy 9am Eastern stamps, in daylight and standard time.
        ("nssp/20240418/socrata_20240418T090000.csv.gz", "2024-04-18 13:00:00"),
        ("nssp/20260116/socrata_20260116T090000.csv.gz", "2026-01-16 14:00:00"),
        # Live pulls and github files are UTC, even at 09:00:00 exactly.
        ("nssp/20260417/socrata_20260417T161052.csv.gz", "2026-04-17 16:10:52"),
        ("nssp/20260123/socrata_20260123T090000.csv.gz", "2026-01-23 09:00:00"),
        ("nssp/20250618/github_20250618T090000.parquet", "2025-06-18 09:00:00"),
        # Other pipelines are never shifted.
        ("nhsn/20250101/main_20250101T090000.parquet", "2025-01-01 09:00:00"),
    ],
)
def test_nssp_legacy_eastern_stamps(key, expected):
    assert queue_ts_from_key(key) == expected


def test_key_without_timestamp_raises():
    with pytest.raises(ValueError):
        queue_ts_from_key("geomap/geocorr_2020.csv")


@pytest.mark.parametrize(
    "key, expected",
    [
        ("nhsn/20260918/main_20260918T140322.parquet", "2026-09-18 14:03:22"),
        # A file stamped after its folder date versions at the folder day's last second.
        ("nhsn/20241211/prelim_20241216T150000.csv.gz", "2024-12-11 23:59:59"),
        ("flusurv/20260904/grasp_20260908T174144.csv.gz", "2026-09-04 23:59:59"),
    ],
)
def test_nominal_ts_from_key(key, expected):
    assert nominal_ts_from_key(key) == expected


@pytest.mark.parametrize(
    "key",
    ["nhsn/20260918/main_20260917T140322.parquet", "claims__2021_11_01t14_30", "nhsn/main_20260918T140322.parquet"],
)
def test_nominal_ts_from_key_rejects(key):
    with pytest.raises(ValueError):
        nominal_ts_from_key(key)
