"""tasks for delphi_claims"""

from pathlib import Path

import structlog
from airflow.exceptions import AirflowFailException
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.sdk import Asset, task
from airflow.timetables.interval import CronDataIntervalTimetable

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_claims.utils.constants as CONST
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.utils.helper_functions import get_asset_metadata_value, print_asset_metadata
from dags.delphi_claims.utils.claims_utils import parse_claims_ftp_filename

# county and hrr are already present in the data
OTHER_GEOS = ["msa", "hhs", "state", "nation"]

FTP_ROOT_DIR = "/claims/receiving"
# note that we're using this crosswalk version because there is at least one fips code missing
# from geocorr that is used in this dataset

schedule = CronDataIntervalTimetable("0 0 * * *", timezone="UTC")


claims_asset = Asset(CONST.ASSET_NAME)


@task(
    inlets=[claims_asset],
    trigger_rule="none_failed_min_one_success",
    map_index_template="{{ table_postfix }}",
)
def create_normalized(geo_level_col, geo_prefix, table_postfix, **context):
    """Create a normalized table for the from the raw one. Note that this WILL always destroy the later table."""
    geo_table_postfix = geo_prefix + "_" + table_postfix
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/claims/normalize_claims.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": "raw_" + table_postfix,
            "to_table_name": geo_table_postfix,
            "data_columns": CONST.DATA_COLUMNS,
            "current_date": get_asset_metadata_value(context["triggering_asset_events"], claims_asset, "date").format(
                "YYYY-MM-DD"
            ),
            "geo_level_col": geo_level_col,
            "data_start_date": CONST.DATA_START_DATE,
        },
        context=context,
    )
    # go no further if there are rows that are partially missing data
    partial_rows = pg_hook.get_records(
        f"""
    SELECT count(*) FROM claims_data.raw_{table_postfix} WHERE
    denominator IS NULL OR flu1 IS NULL OR covid_like IS NULL or mixed IS NULL;
    """
    )
    if partial_rows[0][0] > 0:
        print("There are rows with partial values. These need to be handled separately or fully excluded.")
        raise AirflowFailException()
    return geo_table_postfix


@task
def calc_seven_day_sum(table_postfix, **context):
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/common/calculate_parallel_seven_day_sum.sql"),
        params={
            "source_table_name": table_postfix,
            "result_table_name": "summed_" + table_postfix,
            "signal_cols": CONST.DATA_COLUMNS,
            "source": CONST.PIPELINE_ID,
            "min_allowed_week_size": 5,
        },
        context=context,
    )
    return "summed_" + table_postfix


@task(inlets=[claims_asset])
def get_table_postfix(triggering_asset_events):
    """There may be several chunks, but they all go to the same table. This also
    prints out relevant attributes of the asset to make tracing backwards
    easier."""
    print_asset_metadata(triggering_asset_events, claims_asset, logger)
    return get_asset_metadata_value(triggering_asset_events, claims_asset, "table_postfix")


@task
def create_long_table(table_postfix, overwrite, **context):
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    table_name = "long_" + table_postfix
    pg_hook.run_template(
        sql=Path("include/sql/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": table_name,
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "time_value": "DATE",
                "value": "DOUBLE PRECISION",
            },
            "overwrite": overwrite,
        },
        context=context,
    )
    pg_hook.run_template(
        f"CREATE INDEX ON {CONST.PIPELINE_ID}.{table_name} (geo_type, signal, time_value);", params={}, context=context
    )
    return table_name


@task
def censor_ratio_and_insert(geo_level, table_postfix, indicator_source, **context):
    """remove the entries which have fewer than CENSOR_THRESHOLD entries."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/claims/censor_ratio_insert.sql"),
        params={
            "pipeline_id": CONST.PIPELINE_ID,
            "source_table": "summed_" + geo_level + "_" + table_postfix,
            "long_table": "long_" + table_postfix,
            "censor_threshold": CONST.CENSOR_THRESHOLD,
            "unknown_signal_start_date": CONST.UNKNOWN_SIGNAL_START_DATE,
            "covid_includes_unknown_end_date": CONST.COVID_INCLUDES_UNKNOWN_END_DATE,
            "geo_level": geo_level,
            "indicator_source": indicator_source,
        },
        context=context,
    )


@task
def get_relevant_file_dicts(date_range: tuple[str, str], **context) -> list[dict]:
    """For determining the files to pull from the FTP for this particular run.
    Filter down to files between the start date and end date. chunks
    must be processed together; everything else should be put through the
    pipeline separately.

    Parameters
    ----------
    date_range:
    Returns
    -------
    list_of_file_dicts: a dictionary with the entries
    filenames, date, source, chunk, table_pre-exists
    """
    logger = structlog.get_logger("airflow.task")

    start_date, end_date = date_range
    ssh_hook = SSHHook(ssh_conn_id=CONST.FTP_CONN_ID)
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    paramiko_client = ssh_hook.get_conn()
    sftp_client = paramiko_client.open_sftp()
    sftp_client.chdir(CONST.FTP_ROOT_DIR)
    # organize the file_dicts by load_table
    table_postfix_dict = {}
    logger.info("looking for files", start_date=start_date, end_date=end_date)
    for file_obj in sftp_client.listdir_attr():
        file_dict = parse_claims_ftp_filename(file_obj)
        # first make sure that we're inserting this file at all
        if file_dict is not None and start_date <= file_dict["date"] and file_dict["date"] < end_date:
            for key, value in file_dict.items():
                logger.debug(f"{key}: {value}")
            table_postfix = file_dict["table_postfix"]
            if table_postfix in table_postfix_dict:
                # add another file to the list for this case
                table_postfix_dict[table_postfix]["filenames"] += file_dict["filenames"]
            else:
                table_postfix_dict[table_postfix] = file_dict

            # check whether the table existed before this pipeline started
            pre_exists = pg_hook.get_records(
                sql=f"""
                SELECT EXISTS (
                    SELECT FROM information_schema.tables
                    WHERE  table_schema = '{CONST.PIPELINE_ID}'
                    AND    table_name   = 'raw_{file_dict["table_postfix"]}'
                );""",
            )
            file_dict["table_pre-exists"] = pre_exists[0][0]
            file_dict["report_date"] = context["ds_nodash"]

            # add dag level parameters
            for param_name in GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS.keys():
                file_dict[param_name] = context["params"][param_name]

    sftp_client.chdir("")
    relevant_file_dicts = list(table_postfix_dict.values())
    if len(relevant_file_dicts) > 0:
        return relevant_file_dicts
    else:
        raise ValueError("No relevant data.")
