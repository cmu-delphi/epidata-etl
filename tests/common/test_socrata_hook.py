import json
from unittest.mock import patch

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
            mock_get_all.assert_called_once_with(dataset_id)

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