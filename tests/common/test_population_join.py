from pathlib import Path
from unittest.mock import patch

import polars as pl
from dags.delphi_population.utils.population_tasks import join_years_upload_postgres
from polars.testing import assert_frame_equal

from tests.conftest import CONSTS

CENSUS_DATA_SAMPLE_ROOT = CONSTS.DATA_PATH_SAMPLE / "census"
dataset_ids = {"B01003_001E": "population", "B01003_001M": "margin"}


@patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.download_file")
def test_population_join(mock_download_file):
    test_data_2022 = pl.read_csv(Path(CENSUS_DATA_SAMPLE_ROOT, "state_pop_margin_2022.csv"))
    test_data_2023 = pl.read_csv(Path(CENSUS_DATA_SAMPLE_ROOT, "state_pop_margin_2023.csv"))

    def write_test_data_to_temp_file(**kwargs):
        local_path = kwargs["local_path"]
        key = kwargs["key"]
        """Write the appropriate test data to the temp file based on the S3 key."""
        if "2022" in key:
            test_data_2022.write_csv(local_path + "state_pop_margin_2022.csv")
            return local_path + "state_pop_margin_2022.csv"
        elif "2023" in key:
            test_data_2023.write_csv(local_path + "state_pop_margin_2023.csv")
            return local_path + "state_pop_margin_2023.csv"

    mock_download_file.side_effect = write_test_data_to_temp_file

    records = join_years_upload_postgres.function(
        list_of_year_filenames=[
            (2022, "DAG_ID/pull_data_pop_state_2022__ds_nodash.csv.gz"),
            (2023, "DAG_ID/pull_data_pop_state_2023__ds_nodash.csv.gz"),
        ],
        geo_level=("state", "state"),
        dataset_ids=dataset_ids,
        schema="population",
        table_name="unused",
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
