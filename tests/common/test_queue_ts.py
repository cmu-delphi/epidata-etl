import pendulum
import pytest

from dags.common.core.queue_ts import queue_ts_from_key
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
