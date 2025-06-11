import json
from unittest import mock
from unittest.mock import patch

import pandas as pd
import pytest
import requests_mock

from dags.common.hooks import socrata_hook

from tests.conftest import SOCRATA_DATA_FILEPATH


@pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem)
def test_socrata_hook(mock_socrata_conn, filepath):
    dataset_id = "test_id"
    limit = 50000
    offset = 0

    with open(filepath, "r") as f:
        test_data = json.load(f)
        expected_responses = [test_data, {}]
        with requests_mock.Mocker() as m:
            for json_data in expected_responses:
                m.get(f"http://localhost/resource/{dataset_id}.json?$limit={limit}&$offset={offset}", json=json_data)
                offset += limit
            # Mock Socrata client and its get method
            hook = socrata_hook.SocrataHook(dataset_id=dataset_id)
            records = hook.get_data()

        assert test_data == records
