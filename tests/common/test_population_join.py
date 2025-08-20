import json
from pathlib import Path
from unittest.mock import patch

import polars as pl
from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.delphi_population.utils.population_tasks import pull_s3_join_years
from polars.testing import assert_frame_equal

from tests.conftest import CONSTS

CENSUS_DATA_SAMPLE_ROOT = CONSTS.DATA_PATH_SAMPLE / "census"
dataset_ids = {"B01003_001E": "population", "B01003_001M": "margin"}


def test_population_join():
    with open(Path(CENSUS_DATA_SAMPLE_ROOT, "state_pop_margin_2022.json"), "r") as f:
        test_data_2022 = json.load(f)
    with open(Path(CENSUS_DATA_SAMPLE_ROOT, "state_pop_margin_2023.json"), "r") as f:
        test_data_2023 = json.load(f)

    def switch_on_year(self, key_value: str, conn_id: str = "aws_default"):
        if "2022" in key_value:
            return test_data_2022
        elif "2023" in key_value:
            return test_data_2023


    with patch.object(S3HookDelphi, 's3_json_to_list_of_dicts', new=switch_on_year):
        records = pull_s3_join_years.function(
            list_of_year_filenames=[
                (2022, "DAG_ID/pull_data_pop_state_2022__ds_nodash.json.gz"),
                (2023, "DAG_ID/pull_data_pop_state_2023__ds_nodash.json.gz"),
            ],
            geo_level=("state", "state"),
            dataset_ids=dataset_ids,
            ds_nodash="20250615",
            load=False,
        )

        constructed_result = (
            pl.concat(
                (
                    pl.DataFrame(test_data_2022).with_columns(pl.lit(2022).alias("year")),
                    pl.DataFrame(test_data_2023).with_columns(pl.lit(2023).alias("year")),
                )
            )
            .rename(dataset_ids)
            .rename({"state": "geo_value"})
            .with_columns(geo_type=pl.lit("state"))
            .sort(["geo_value", "year"])
            .select("geo_type", "geo_value", "year", "population", "margin")
        )
        # construct the expected result
        assert_frame_equal(constructed_result, records)
