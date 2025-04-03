import json
from unittest.mock import patch

import pandas as pd
import pytest
from dags.common.hooks import socrata_hook

from tests.conftest import SOCRATA_DATA_FILEPATH


@pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem)
def test_socrata_hook(filepath):
    with patch("sodapy.Socrata.get") as mock_get:
        with open(filepath, "r") as f:
            test_data = json.load(f)

        # Mock Socrata client and its get method
        mock_get.side_effect = [test_data, []]
        hook = socrata_hook.SocrataHook("test")
        df = hook.get_data("test_id")

        assert pd.DataFrame(test_data).equals(df)
