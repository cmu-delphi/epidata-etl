import json
from unittest.mock import patch, call

import pytest

from dags.common.hooks import socrata_hook

from tests.conftest import SOCRATA_DATA_FILEPATH, SOCRATA_METADATA_FILEPATH


@pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem)
def test_socrata_hook_get_data(mock_socrata_conn, filepath):
    dataset_id = "test_id"

    with open(filepath, "r") as f:
        test_data = json.load(f)

        # Mock the Socrata client's get_all method directly
        with patch('sodapy.Socrata.get_all') as mock_get_all:
            mock_get_all.return_value = test_data

            # Create and test the hook
            hook = socrata_hook.SocrataHook(dataset_id=dataset_id)
            records = hook.get_data()

            # Verify the results
            assert test_data == records
            mock_get_all.assert_called_once_with(dataset_id, limit=socrata_hook.SocrataHook.SOCRATA_MAX_LIMIT)

@pytest.mark.parametrize("filepath", SOCRATA_METADATA_FILEPATH, ids=lambda filepath: filepath.stem)
def test_socrata_hook_get_metadata(mock_socrata_conn, filepath):
    dataset_id = "test_id"

    with open(filepath, "r") as f:
        test_data = json.load(f)

        # Mock the Socrata client's get_all method directly
        with patch('sodapy.Socrata.get_metadata') as mock_get_metadata:
            mock_get_metadata.return_value = test_data

            # Create and test the hook
            hook = socrata_hook.SocrataHook(dataset_id=dataset_id)
            records = hook.get_metadata()

            # Verify the results
            assert test_data == records
            mock_get_metadata.assert_called_once_with(dataset_id)

@pytest.mark.parametrize("filepath", SOCRATA_METADATA_FILEPATH, ids=lambda filepath: filepath.stem)
def test_get_row_count(mock_socrata_conn, filepath):
    dataset_id = "test_id"

    with open(filepath, "r") as f:
        test_data = json.load(f)

        # Mock the Socrata client's get_metadata method directly
        with patch('sodapy.Socrata.get_metadata') as mock_get_metadata:
            mock_get_metadata.return_value = test_data

            # Create and test the hook
            hook = socrata_hook.SocrataHook(dataset_id=dataset_id)
            row_count = hook.get_row_count()

            # Verify the results
            expected_count = int(test_data.get("columns", [{}])[0].get("cachedContents", {}).get("count", 0))
            assert row_count == expected_count
            mock_get_metadata.assert_called_once_with(dataset_id)

@pytest.mark.parametrize("badfilepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem)
def test_get_row_count_fail(mock_socrata_conn, badfilepath):
    # Test case for SocrataHook.get_row_count when expected field is not available in metadata
    dataset_id = "test_id"

    with open(badfilepath, "r") as f:
        test_data = json.load(f)

        # Mock the Socrata client's get_metadata method directly
        with patch('sodapy.Socrata.get_metadata') as mock_get_metadata:
            mock_get_metadata.return_value = test_data

            # Create and test the hook
            hook = socrata_hook.SocrataHook(dataset_id=dataset_id)

            # Verify that an exception is raised when the count is not found
            with pytest.raises(ValueError):
                hook.get_row_count()

def test_get_chunk_limit_smaller_than_socrata_limit(mock_socrata_conn):
    dataset_id = "test_id"
    offset = 0
    chunk_size = 200000
    limit = 40000

    with patch('sodapy.Socrata.get') as mock_get:
        mock_get.return_value = [{"col1":"val1","col2":"val2"} for i in range(limit)]

        # Create and test the hook
        hook = socrata_hook.SocrataHook(dataset_id=dataset_id)
        results = hook.get_chunk(offset, chunk_size, limit)
        assert hook.SOCRATA_MAX_LIMIT >= limit, "Limit should match Socrata's max limit for this test case"

        assert len(results) == chunk_size

        calls = [
            call(dataset_id, limit=limit, offset=i*limit) for i in range(4)
        ]
        mock_get.assert_has_calls(calls, any_order=False)


def test_get_chunk_limit_bigger_than_socrata_limit(mock_socrata_conn, mocker):
    dataset_id = "test_id"
    offset = 0
    chunk_size = 200000
    limit = 60000

    # Mock the Socrata client's get method directly
    with patch('sodapy.Socrata.get') as mock_get:
        hook = socrata_hook.SocrataHook(dataset_id=dataset_id)
        mock_get.return_value = [{"col1":i, "col2":i} for i in range(hook.SOCRATA_MAX_LIMIT)]
        results = hook.get_chunk(offset, chunk_size, limit)
        assert hook.SOCRATA_MAX_LIMIT < limit, "Limit must be bigger than Socrata's max limit for this test case"

        assert len(results) == chunk_size

        calls = [
            call(dataset_id, limit=hook.SOCRATA_MAX_LIMIT, offset=hook.SOCRATA_MAX_LIMIT*i) for i in range(4)
        ]
        mock_get.assert_has_calls(calls, any_order=False)


