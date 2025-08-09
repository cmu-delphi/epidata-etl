import json
from pathlib import Path
from unittest.mock import patch

from dags.common.hooks import census_hook

from tests.conftest import CONSTS

CENSUS_DATA_SAMPLE_ROOT = CONSTS.DATA_PATH_SAMPLE / "census"

def test_census_hook(mock_airflow_connections):
    hook = census_hook.CensusHook("census_default")
    with patch("census.core.Client.get") as mock_get:
        with open(Path(CENSUS_DATA_SAMPLE_ROOT, "state_pop_margin_2022.json"), "r") as f:
            test_data_2022 = json.load(f)
        with open(Path(CENSUS_DATA_SAMPLE_ROOT, "state_pop_margin_2023.json"), "r") as f:
            test_data_2023 = json.load(f)
        def switch_on_year(*args, **kwargs):
            if kwargs["year"] == 2022:
                return test_data_2022
            elif kwargs["year"] == 2023:
                return test_data_2023

        # Mock Census client and its get method
        mock_get.side_effect = switch_on_year
        record_2022 = hook.get_acs5_data({"B01003_001E": "population", "B01003_001M": "margin"}, ("state", "state"), year = 2022)
        assert record_2022 == (2022, test_data_2022)

        record_2023 = hook.get_acs5_data({"B01003_001E": "population", "B01003_001M": "margin"}, ("state", "state"), year = 2023)
        assert record_2023 == (2023, test_data_2023)
