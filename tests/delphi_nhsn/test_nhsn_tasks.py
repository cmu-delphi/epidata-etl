"""Tests for delphi_nhsn.utils.nhsn_tasks"""

from pathlib import Path

import pytest

from dags.delphi_nhsn.utils import nhsn_tasks
from tests.conftest import get_callable_from_task


def test_extract_present_nation(mocker):
    """Test extract_present for nation geography."""
    mock_pg_hook_cls = mocker.patch(
        "dags.delphi_nhsn.utils.nhsn_tasks.PostgresHookDelphi",
    )
    mock_pg_hook = mock_pg_hook_cls.return_value

    context = {}
    result = nhsn_tasks.extract_present(
        "20240101",
        "load_prefix",
        "nation",
        "signal1",
        **context,
    )

    assert result == "signal1__nation__20240101"
    mock_pg_hook.run_template.assert_called_once()
    _, kwargs = mock_pg_hook.run_template.call_args
    sql = kwargs["sql"]
    assert "geo_value in ('us','usa')" in sql


def test_extract_present_state(mocker):
    """Test extract_present for state geography."""
    mock_pg_hook_cls = mocker.patch(
        "dags.delphi_nhsn.utils.nhsn_tasks.PostgresHookDelphi",
    )
    mock_pg_hook = mock_pg_hook_cls.return_value

    context = {}
    result = nhsn_tasks.extract_present(
        "20240101",
        "load_prefix",
        "state",
        "signal1",
        **context,
    )

    assert result == "signal1__state__20240101"
    _, kwargs = mock_pg_hook.run_template.call_args
    sql = kwargs["sql"]
    assert "geo_value not in ('us','usa') AND geo_value NOT LIKE '%region%'" in sql


def test_extract_present_hhs(mocker):
    """Test extract_present for hhs geography."""
    mock_pg_hook_cls = mocker.patch(
        "dags.delphi_nhsn.utils.nhsn_tasks.PostgresHookDelphi",
    )
    mock_pg_hook = mock_pg_hook_cls.return_value

    context = {}
    result = nhsn_tasks.extract_present(
        "20240101",
        "load_prefix",
        "hhs",
        "signal1",
        **context,
    )

    assert result == "signal1__hhs__20240101"
    _, kwargs = mock_pg_hook.run_template.call_args
    sql = kwargs["sql"]
    assert "geo_value not in ('us','usa') AND geo_value LIKE '%region%'" in sql
    assert "REPLACE(geo_value, 'region ', '')" in sql


def test_extract_present_invalid_geo(mocker):
    """Test extract_present raises ValueError for invalid geography."""
    context = {}
    with pytest.raises(ValueError, match="non-supported geo_res"):
        nhsn_tasks.extract_present(
            "20240101",
            "load_prefix",
            "invalid_geo",
            "signal1",
            **context,
        )


def test_merge_nhsn_into_long_table(mocker):
    """Test merge_nhsn_into_long_table function."""
    mock_pg_hook_cls = mocker.patch(
        "dags.delphi_nhsn.utils.nhsn_tasks.PostgresHookDelphi",
    )
    mock_pg_hook = mock_pg_hook_cls.return_value

    mocker.patch.object(
        nhsn_tasks.CONST,
        "LONG_TABLE_NAME",
        "long_table",
    )

    context = {}
    nhsn_tasks.merge_nhsn_into_long_table(
        "signal1",
        "nation",
        "load_prefix",
        "20240101",
        **context,
    )

    mock_pg_hook.run_template.assert_called_once()
    _, kwargs = mock_pg_hook.run_template.call_args
    sql = kwargs["sql"]
    assert "INSERT INTO" in sql
    assert "signal1__nation__20240101" in sql
    assert "'source'" in sql
    assert "fill_method" in sql


def test_nhsn_geomapping(mocker):
    """Test nhsn_geomapping task."""
    geomapping_fn = get_callable_from_task(nhsn_tasks.nhsn_geomapping)

    # Mock the helper functions
    mock_extract = mocker.patch(
        "dags.delphi_nhsn.utils.nhsn_tasks.extract_present",
        return_value="extracted_table",
    )
    mock_merge = mocker.patch(
        "dags.delphi_nhsn.utils.nhsn_tasks.merge_nhsn_into_long_table",
    )

    context = {}
    geomapping_fn(
        "load_prefix",
        "20240101",
        ["signal1", "signal2"],
        ["nation", "state"],
        **context,
    )

    # Should call extract and merge for each signal/geo combination
    assert mock_extract.call_count == 4  # 2 signals * 2 geos
    assert mock_merge.call_count == 4  # 2 signals * 2 geos
