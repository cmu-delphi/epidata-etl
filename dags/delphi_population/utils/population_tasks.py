"""Tasks composed of python functions exclusive to population."""

import io
import os

import polars as pl
from airflow.decorators import task
from airflow.utils.trigger_rule import TriggerRule
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.delphi_population.utils.constants import POPULATION_COLUMNS


@task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
def pull_s3_join_years(
    list_of_year_filenames: list[str],
    geo_level: tuple[str, str],
    dataset_ids: dict[str, str],
    ds_nodash: str,
    load: bool = True,
):
    """Join multiple years of census results into a normalized DataFrame.

    Parameters
    ----------
    list_of_year_filenames: a list of tuples of the form (year, json_result), as
        created by a CensusOperator
    geo_level: the geo level used
    dataset_ids: the dictionary of dataset name mappings
    load: whether to return or load the value into postgres
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id="postgres_default")
    s3_hook = S3HookDelphi(aws_conn_id="aws_default")
    list_of_year_results = [
        s3_hook.s3_json_to_list_of_dicts(filename, os.getenv("AWS_S3_BUCKET")) for filename in list_of_year_filenames
    ]

    polars_results = []
    # translate each result into a DataFrame and add a year column
    for year_res in list_of_year_results:
        year, res = year_res
        single_polars = pl.from_dicts(res).with_columns(pl.lit(year).alias("year"))
        if geo_level[0] == "zip code tabulation area":
            single_polars = single_polars.drop("state", strict=False)
        polars_results.append(single_polars)
    yearly_pop = pl.concat(polars_results)
    # county data separates the fips into separate columns, so we concatenate
    if geo_level[0] == "county":
        yearly_pop = yearly_pop.with_columns(county=pl.col("state") + pl.col("county")).drop("state")
    # rename the data columns, and "lengthen" the `geo_level` into a separate column
    yearly_pop = (
        yearly_pop.rename(dataset_ids)
        .rename({geo_level[0]: "geo_value"})
        .with_columns(geo_type=pl.lit(geo_level[1]))
        .sort(["geo_value", "year"])
        .select("geo_type", "geo_value", "year", *(dataset_ids.values()))
    )
    if load:
        # convert polars df to a csv stream and COPY
        byte_stream = io.BytesIO()
        yearly_pop.write_csv(byte_stream)
        byte_stream.seek(0)
        pg_hook.write_polars_df_to_postgres(
            df=yearly_pop,
            schema_types=POPULATION_COLUMNS,
            postgres_table_name=f"population.population_yearly_{ds_nodash}",
            mode="create",
        )
        return None
    else:
        return yearly_pop
