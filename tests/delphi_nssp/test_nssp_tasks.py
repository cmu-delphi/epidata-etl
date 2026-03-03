"""Tests for delphi_nssp.utils.nssp_tasks"""

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from dags.delphi_nssp.utils import nssp_tasks
from tests.conftest import get_callable_from_task


@pytest.mark.parametrize(
    "geo_res,expected_where_segment,expected_geo_value_segment",
    [
        (
            "nation",
            "data_table.geography = 'United States'",
            "'us' as geo_value",
        ),
        (
            "county",
            "data_table.county != 'All' AND data_table.geography != 'United States'",
            "data_table.fips as geo_value",
        ),
        (
            "hsa_nci",
            "data_table.hsa_nci_id IS NOT NULL AND data_table.hsa_nci_id != 'All'",
            "data_table.hsa_nci_id as geo_value",
        ),
    ],
    ids=["nation", "county", "hsa_nci"],
)
def test_extract_present_geo_expected_sql_segments(
    mocker,
    geo_res,
    expected_where_segment,
    expected_geo_value_segment,
):
    """Parameterize expected SQL fragments for _extract_present_geo."""
    mock_pg_hook = MagicMock()

    context = {}
    result = nssp_tasks._extract_present_geo(
        mock_pg_hook,
        context,
        "20240101",
        "load_prefix",
        geo_res,
        "signal1",
    )

    assert result == f"signal1__{geo_res}__20240101"
    mock_pg_hook.run_template.assert_called_once()
    _, kwargs = mock_pg_hook.run_template.call_args
    sql = kwargs["sql"]
    assert expected_where_segment in sql
    assert expected_geo_value_segment in sql


@pytest.mark.parametrize(
    "geo_res,fill_type,expected_from_table,expected_fill_method_segment",
    [
        (
            "nation",
            "",
            "signal1__nation__20240101",
            "'source' as fill_method",
        ),
        (
            "state",
            "zero",
            "signal1_fz__state__20240101",
            "'source' as fill_method",
        ),
        (
            "hhs",
            "zero",
            "signal1_fz__hhs__20240101",
            "'zero' as fill_method",
        ),
        (
            "msa",
            "ave",
            "signal1_fa__msa__20240101",
            "'ave' as fill_method",
        ),
    ],
    ids=[
        "extract_only_nation",
        "state_zero_forces_source",
        "non_state_zero_fill",
        "non_state_ave_fill",
    ],
)
def test_merge_geo_into_long_table_expected_sql_segments(
    mocker,
    geo_res,
    fill_type,
    expected_from_table,
    expected_fill_method_segment,
):
    """Parameterize expected SQL fragments for _merge_geo_into_long_table."""
    mocker.patch.object(
        nssp_tasks.CONST,
        "EXTRACT_ONLY_GEOS",
        ["nation"],
    )

    mock_pg_hook = MagicMock()
    context = {}
    nssp_tasks._merge_geo_into_long_table(
        mock_pg_hook,
        context,
        "signal1",
        geo_res,
        fill_type,
        "load_prefix",
        "20240101",
        "value",
    )

    mock_pg_hook.run_template.assert_called_once()
    _, kwargs = mock_pg_hook.run_template.call_args
    sql = kwargs["sql"]
    assert expected_from_table in sql
    assert expected_fill_method_segment in sql


def test_merge_geo_into_long_table_state_ave_fill_skipped(mocker):
    """Test _merge_geo_into_long_table skips state with ave fill (duplicate of zero)."""
    mock_pg_hook = MagicMock()

    context = {}
    nssp_tasks._merge_geo_into_long_table(
        mock_pg_hook,
        context,
        "signal1",
        "state",
        "ave",
        "load_prefix",
        "20240101",
        "value",
    )

    # Should not call run_template because it's skipped
    mock_pg_hook.run_template.assert_not_called()


def test_normalize_nssp_table(mocker):
    """Test normalize_nssp_table task."""
    normalize_fn = get_callable_from_task(nssp_tasks.normalize_nssp_table)

    mock_pg_hook_cls = mocker.patch(
        "dags.delphi_nssp.utils.nssp_tasks.PostgresHookDelphi",
    )
    mock_pg_hook = mock_pg_hook_cls.return_value

    # Mock _get_table_columns to return some columns
    mocker.patch(
        "dags.delphi_nssp.utils.nssp_tasks._get_table_columns",
        return_value=["col1", "col2", "buildnumber", "week_end"],
    )

    # Mock constants
    mocker.patch.object(
        nssp_tasks.CONST,
        "SIGNALS_MAP",
        {"old_col": "new_col"},
    )
    mocker.patch.object(
        nssp_tasks.CONST,
        "DATE_COLUMN_NAME",
        "week_end",
    )
    mocker.patch.object(
        nssp_tasks.CONST,
        "RAW_VALUE_COLUMNS",
        ["col1", "col2"],
    )
    mocker.patch.object(
        nssp_tasks.CONST,
        "ALL_COLUMNS",
        {"col1": "int4", "col2": "text"},
    )

    context = {}
    normalize_fn("20240101", "load_prefix", "normalized_table", **context)

    mock_pg_hook.run_template.assert_called_once()
    _, kwargs = mock_pg_hook.run_template.call_args
    assert kwargs["sql"] == Path("include/sql/nssp/normalize_nssp_table.sql")
    params = kwargs["params"]
    assert params["from_table_name"] == "load_prefix_20240101"
    assert params["to_table_name"] == "normalized_table"
    assert params["includes_buildnumber"] is True

@pytest.mark.parametrize(
    "geo_res,expected_filter_cond,expected_from_geo_col",
    [
        (
            "state",
            "data_table.county = 'All' AND data_table.geography != 'United States'",
            "geography",
        ),
        (
            "hhs",
            "data_table.county = 'All' AND data_table.geography != 'United States'",
            "geography",
        ),
        (
            "hrr",
            "data_table.county != 'All' AND data_table.geography != 'United States'",
            "fips",
        ),
        (
            "msa",
            "data_table.county != 'All' AND data_table.geography != 'United States'",
            "fips",
        ),
    ],
    ids=["state", "hhs", "hrr", "msa"],
)
def test_nssp_geomapping(geo_res, expected_filter_cond, expected_from_geo_col, mocker):
    """Test nssp_geomapping task."""
    geomapping_fn = get_callable_from_task(nssp_tasks.nssp_geomapping)

    # Mock _get_table_columns
    mocker.patch(
        "dags.delphi_nssp.utils.nssp_tasks._get_table_columns",
        return_value=["signal1", "signal2"],
    )

    # Mock constants
    mocker.patch.object(
        nssp_tasks.CONST,
        "SIGNALS_MAP",
        {"signal1": "mapped_signal1", "signal2": "mapped_signal2"},
    )
    mocker.patch.object(
        nssp_tasks.CONST,
        "GEOS",
        [geo_res],
    )

    # Mock helper functions
    mock_extract = mocker.patch(
        "dags.delphi_nssp.utils.nssp_tasks._extract_present_geo",
        return_value="extracted_table",
    )
    mock_merge = mocker.patch(
        "dags.delphi_nssp.utils.nssp_tasks._merge_geo_into_long_table",
    )
    mock_run_geomap = mocker.patch(
        "dags.delphi_nssp.utils.nssp_tasks.run_geomap",
    )

    context = {}
    geomapping_fn("20240101", "load_prefix", 1, "value", **context)

    # Should extract present geos
    assert mock_extract.call_count > 0
    assert mock_merge.call_count > 0
    # Should run geomapping for non-present geos
    assert mock_run_geomap.call_count > 0

    assert mock_run_geomap.call_args.kwargs["filter_conditions"] == expected_filter_cond
    assert mock_run_geomap.call_args.kwargs["from_geo_col"] == expected_from_geo_col


