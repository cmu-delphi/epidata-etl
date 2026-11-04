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
        # FluView replay keys put the issue before the stamp.
        ("fluview/20031128/nat_200347_20031128T150000.zip", "2003-11-28 15:00:00"),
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
