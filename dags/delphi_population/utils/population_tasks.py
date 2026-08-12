"""Tasks composed of python functions exclusive to population."""

from airflow.sdk import task
from airflow.task.trigger_rule import TriggerRule

from dags.delphi_population.utils.constants import POPULATION_COLUMNS


@task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
def join_years_upload_postgres(
    db_conn_id: str,
    aws_conn_id: str,
    s3_bucket: str,
    list_of_year_filenames: list[tuple[int, str]],
    geo_level: tuple[str, str],
    dataset_ids: dict[str, str],
    schema: str,
    table_name: str,
    load: bool = True,
):
    """Join multiple years of census results into a normalized DataFrame.

    Parameters
    ----------
    list_of_year_filenames: a list of (year, s3_key) tuples, as created by a CensusOperator
    geo_level: the geo level used
    dataset_ids: the dictionary of dataset name mappings
    schema: the postgres schema to write to
    table_name: the postgres table to write to
    load: whether to return or load the value into postgres
    """
    import tempfile

    import polars as pl
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
    from dags.common.pipeline.utils.helper_functions import log_rows

    pg_hook = PostgresHookDelphi(postgres_conn_id=db_conn_id)
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)

    polars_results = []
    # translate each result into a DataFrame and add a year column
    for year, s3_key in list_of_year_filenames:
        # Read to Polars from S3.
        with tempfile.TemporaryDirectory() as tmp_dir:
            downloaded_path = s3_hook.download_file(
                key=s3_key, bucket_name=s3_bucket, local_path=tmp_dir, preserve_file_name=True
            )
            single_polars = pl.read_csv(downloaded_path).with_columns(pl.lit(year).alias("year"))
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
        pg_hook.write_polars_df_to_postgres(
            df=yearly_pop,
            schema_types=POPULATION_COLUMNS,
            postgres_table_name=f"{schema}.{table_name}",
            mode="create",
        )
        log_rows(pg_hook, schema, table_name, step="loaded")
        return None
    else:
        return yearly_pop
