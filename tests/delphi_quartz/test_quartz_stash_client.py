from unittest import mock

import pendulum

import pytest

from dags.delphi_quartz.utils.quartz_stash_client import (
    drops_in_range,
    build_lake_filename,
    find_next_stash_drop,
    get_stash_csv_keys,
    list_stash_drops,
    parse_drop_folder,
)


def test_parse_drop_folder():
    assert parse_drop_folder("2026_08_14_11_43") == pendulum.datetime(2026, 8, 14, 11, 43, tz="UTC")


def test_build_lake_filename_embeds_drop_timestamp():
    filename = build_lake_filename("2026_08_14_11_43", lake_prefix="covid", pipeline_id="quartz")
    assert filename == "quartz/20260814/covid_20260814T114300.csv.gz"


def test_build_lake_filename_embeds_drop_timestamp_flu():
    filename = build_lake_filename("2026_08_14_11_43", lake_prefix="flu", pipeline_id="quartz")
    assert filename == "quartz/20260814/flu_20260814T114300.csv.gz"


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_prefixes")
def test_list_stash_drops_sorts_chronologically(mock_list_prefixes):
    mock_list_prefixes.return_value = [
        "quartz-stash/covid/2026_08_14_11_43/",
        "quartz-stash/covid/2025_12_01_09_00/",
        "quartz-stash/covid/2026_01_02_00_00/",
    ]

    drops = list_stash_drops("quartz_default", "localdev", "quartz-stash/covid")

    assert drops == ["2025_12_01_09_00", "2026_01_02_00_00", "2026_08_14_11_43"]


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_prefixes")
def test_list_stash_drops_skips_non_live_format_folders(mock_list_prefixes):
    # Confirmed directly against the real bucket: it also holds ~200 legacy
    # `YYYY_MM_DD`-only folders (a 2020 bulk historical load) and a `backdate/`
    # folder with no date at all -- neither is a live per-drop timestamp, so
    # both must be skipped rather than crashing the whole listing. Same shape
    # for both assays' prefixes.
    mock_list_prefixes.return_value = [
        "quartz-stash/covid/2020_05_26/",
        "quartz-stash/covid/backdate/",
        "quartz-stash/covid/2025_12_01_09_00/",
        "quartz-stash/covid/2026_08_14_11_43/",
    ]

    drops = list_stash_drops("quartz_default", "localdev", "quartz-stash/covid")

    assert drops == ["2025_12_01_09_00", "2026_08_14_11_43"]


@mock.patch("dags.delphi_quartz.utils.quartz_stash_client.get_s3_latest_file_metadata", return_value=None)
@mock.patch("dags.delphi_quartz.utils.quartz_stash_client.list_stash_drops")
def test_find_next_stash_drop_no_lake_history(mock_list_drops, mock_latest):
    mock_list_drops.return_value = ["2026_08_14_11_43"]

    assert (
        find_next_stash_drop(
            "quartz_default", "localdev", "aws_default", "localdev", lake_prefix="covid", stash_prefix="quartz-stash/covid"
        )
        == "2026_08_14_11_43"
    )


@mock.patch("dags.delphi_quartz.utils.quartz_stash_client.list_stash_drops", return_value=[])
def test_find_next_stash_drop_no_drops_at_all(mock_list_drops):
    assert (
        find_next_stash_drop(
            "quartz_default", "localdev", "aws_default", "localdev", lake_prefix="covid", stash_prefix="quartz-stash/covid"
        )
        is None
    )


@mock.patch("dags.delphi_quartz.utils.quartz_stash_client.get_s3_latest_file_metadata")
@mock.patch("dags.delphi_quartz.utils.quartz_stash_client.list_stash_drops")
def test_find_next_stash_drop_already_copied(mock_list_drops, mock_latest):
    from dags.common.asset.utils.helper_functions import S3FileMetadata

    mock_list_drops.return_value = ["2026_08_14_11_43"]
    mock_latest.return_value = S3FileMetadata.from_s3_filename("quartz/20260814/covid_20260814T114300.csv.gz")

    assert (
        find_next_stash_drop(
            "quartz_default", "localdev", "aws_default", "localdev", lake_prefix="covid", stash_prefix="quartz-stash/covid"
        )
        is None
    )


@mock.patch("dags.delphi_quartz.utils.quartz_stash_client.get_s3_latest_file_metadata")
@mock.patch("dags.delphi_quartz.utils.quartz_stash_client.list_stash_drops")
def test_find_next_stash_drop_finds_newer(mock_list_drops, mock_latest):
    from dags.common.asset.utils.helper_functions import S3FileMetadata

    mock_list_drops.return_value = ["2026_08_14_11_43", "2026_08_24_09_00"]
    mock_latest.return_value = S3FileMetadata.from_s3_filename("quartz/20260814/covid_20260814T114300.csv.gz")

    assert (
        find_next_stash_drop(
            "quartz_default", "localdev", "aws_default", "localdev", lake_prefix="covid", stash_prefix="quartz-stash/covid"
        )
        == "2026_08_24_09_00"
    )


@mock.patch("dags.delphi_quartz.utils.quartz_stash_client.get_s3_latest_file_metadata")
@mock.patch("dags.delphi_quartz.utils.quartz_stash_client.list_stash_drops")
def test_find_next_stash_drop_catches_up_oldest_first_after_gap(mock_list_drops, mock_latest):
    # A missed poll cycle (outage, paused DAG) can leave *multiple* uncopied
    # drops sitting in the stash at once. Must return the oldest of them, not
    # the newest -- jumping straight to the newest would silently and
    # permanently skip the ones in between, since the next run's "newest vs.
    # newest already copied" comparison would then look caught up. Three
    # drops here, only the last copied -- the other two are both uncopied,
    # and the older of the two must come back first.
    from dags.common.asset.utils.helper_functions import S3FileMetadata

    mock_list_drops.return_value = ["2026_08_14_11_43", "2026_08_20_09_00", "2026_08_24_09_00"]
    mock_latest.return_value = S3FileMetadata.from_s3_filename("quartz/20260810/covid_20260810T114300.csv.gz")

    assert (
        find_next_stash_drop(
            "quartz_default", "localdev", "aws_default", "localdev", lake_prefix="covid", stash_prefix="quartz-stash/covid"
        )
        == "2026_08_14_11_43"
    )


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_prefixes")
def test_list_stash_drops_flu_prefix(mock_list_prefixes):
    # Same client, same logic, just a different assay's S3 prefix.
    mock_list_prefixes.return_value = [
        "quartz-stash/flu/2026_08_14_11_43/",
        "quartz-stash/flu/2025_12_01_09_00/",
    ]

    drops = list_stash_drops("quartz_default", "localdev", "quartz-stash/flu")

    assert drops == ["2025_12_01_09_00", "2026_08_14_11_43"]


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_keys")
def test_get_stash_csv_keys_returns_every_csv_sorted(mock_list_keys):
    mock_list_keys.return_value = [
        "quartz-stash/covid/2021_05_20_09_10/daily_export_05-19-2021_to_05-19-2021.csv",
        "quartz-stash/covid/2021_05_20_09_10/notes.txt",
        "quartz-stash/covid/2021_05_20_09_10/daily_export_05-18-2021_to_05-18-2021.csv",
    ]

    keys = get_stash_csv_keys("quartz_default", "localdev", "2021_05_20_09_10", "quartz-stash/covid")

    assert keys == [
        "quartz-stash/covid/2021_05_20_09_10/daily_export_05-18-2021_to_05-18-2021.csv",
        "quartz-stash/covid/2021_05_20_09_10/daily_export_05-19-2021_to_05-19-2021.csv",
    ]


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_keys")
def test_get_stash_csv_keys_raises_when_no_csv(mock_list_keys):
    mock_list_keys.return_value = ["quartz-stash/covid/2021_05_20_09_10/notes.txt"]

    with pytest.raises(ValueError, match="at least one CSV"):
        get_stash_csv_keys("quartz_default", "localdev", "2021_05_20_09_10", "quartz-stash/covid")


def test_drops_in_range_keeps_the_whole_end_day():
    drops = ["2024_12_17_09_26", "2024_12_18_10_59", "2024_12_19_09_26"]

    assert drops_in_range(drops, "2024-12-18", "2024-12-18") == ["2024_12_18_10_59"]


def test_drops_in_range_bounds_are_calendar_days():
    drops = ["2024_12_17_23_59", "2024_12_18_00_00", "2024_12_19_09_26", "2024_12_20_00_00"]

    assert drops_in_range(drops, "2024-12-18", "2024-12-19") == ["2024_12_18_00_00", "2024_12_19_09_26"]
