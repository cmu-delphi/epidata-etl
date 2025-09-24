import json
from pathlib import Path
from unittest.mock import patch

import polars as pl
from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.delphi_population.utils.population_tasks import join_years_upload_postgres
from polars.testing import assert_frame_equal

from tests.conftest import CONSTS

CENSUS_DATA_SAMPLE_ROOT = CONSTS.DATA_PATH_SAMPLE / "census"
dataset_ids = {"B01003_001E": "population", "B01003_001M": "margin"}


def test_population_join():
    test_data_2022 = pl.read_csv(Path(CENSUS_DATA_SAMPLE_ROOT, "state_pop_margin_2022.csv"))
    test_data_2023 = pl.read_csv(Path(CENSUS_DATA_SAMPLE_ROOT, "state_pop_margin_2023.csv"))

    def switch_on_year(self, key_value: str, bucket: str, conn_id: str = "aws_default"):
        if "2022" in key_value:
            return test_data_2022
        elif "2023" in key_value:
            return test_data_2023

    with patch.object(S3HookDelphi, "read_file_to_polars", new=switch_on_year):
        records = join_years_upload_postgres.function(
            list_of_year_filenames=[
                (2022, "DAG_ID/pull_data_pop_state_2022__ds_nodash.csv.gz"),
                (2023, "DAG_ID/pull_data_pop_state_2023__ds_nodash.csv.gz"),
            ],
            geo_level=("state", "state"),
            dataset_ids=dataset_ids,
            postgres_table_name = "population.unused",
            load=False,
            db_conn_id="postgres_default",
            aws_conn_id="aws_default",
            s3_bucket="bucket"
        )

        # construct the expected result
        constructed_result = (
            pl.concat(
                (
                    test_data_2022.with_columns(pl.lit(2022).alias("year")),
                    test_data_2023.with_columns(pl.lit(2023).alias("year")),
                )
            )
            .rename(dataset_ids)
            .rename({"state": "geo_value"})
            .with_columns(geo_type=pl.lit("state"))
            .sort(["geo_value", "year"])
            .select("geo_type", "geo_value", "year", "population", "margin")
            .cast({"year": pl.Int32})
        )
        # forward/backward filling converts the int32 into int64
        assert_frame_equal(constructed_result, records)
