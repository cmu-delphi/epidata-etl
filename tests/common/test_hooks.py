import json
from unittest.mock import patch, MagicMock

import pandas as pd
import pytest

from tests.conftest import TEST_ROOT_DIR

from common.hooks import socrata_hook
def test_socrata_hook():
    with patch('sodapy.Socrata.get') as mock_get:
        with open(f"{TEST_ROOT_DIR}/data/page.txt", "r") as f:
            test_data = json.load(f)

        # Mock Socrata client and its get method
        mock_get.side_effect = [test_data, []]
        hook = socrata_hook.SocrataHook("test")
        df = hook.get_data("test_id")

        assert pd.DataFrame(test_data).equals(df)


