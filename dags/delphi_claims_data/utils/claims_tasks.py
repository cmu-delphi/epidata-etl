"""tasks for delphi_claims_data"""

from pathlib import Path

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.sdk import task
from airflow.timetables.interval import CronDataIntervalTimetable

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.asset.utils.helper_functions import apply_backfill_order_flags
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.utils.helper_functions import log_rows
from dags.delphi_claims_data.utils.claims_utils import ClaimsFTPMetadata, parse_claims_ftp_filename

# county and hrr are already present in the data
OTHER_GEOS = ["msa", "hhs", "state", "nation"]

FTP_ROOT_DIR = "/claims/receiving"
# note that we're using this crosswalk version because there is at least one fips code missing
# from geocorr that is used in this dataset

schedule = CronDataIntervalTimetable("0 0 * * *", timezone="UTC")


@task(
    trigger_rule="none_failed_min_one_success",
    map_index_template="{{ source_timestamp_key }}",
)
def create_normalized(geo_level_col, geo_prefix, source_timestamp_key, report_date, **context):
    """Create a normalized table for the from the raw one. Note that this WILL always destroy the later table."""
    geo_source_timestamp_key = geo_prefix + "_" + source_timestamp_key
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/claims/normalize_claims.sql"),
        params={
            "dag_id": CONST.PIPELINE_ID,
            "from_table_name": "raw_" + source_timestamp_key,
            "to_table_name": geo_source_timestamp_key,
            "data_columns": CONST.DATA_COLUMNS,
            "current_date": report_date.format("YYYY-MM-DD"),
            "geo_level_col": geo_level_col,
            "data_start_date": CONST.DATA_START_DATE,
        },
        context=context,
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, geo_source_timestamp_key, step="normalized")
    # go no further if there are rows that are partially missing data
    partial_rows = pg_hook.get_records(
        f"""
    SELECT count(*) FROM claims_data.raw_{source_timestamp_key} WHERE
    denominator IS NULL OR flu1 IS NULL OR covid_like IS NULL or mixed IS NULL;
    """
    )
    if partial_rows[0][0] > 0:
        print("There are rows with partial values. These need to be handled separately or fully excluded.")
        raise AirflowFailException()
    return geo_source_timestamp_key


@task
def calc_seven_day_sum(source_timestamp_key, **context):
    """Smooth each claims data column independently, then rejoin into one wide row per (time_value, geo_value).

    Columns are smoothed separately (rather than melted to long rows) because
    denominator/flu1/covid_like/flu_like/mixed need to stay row-aligned for the
    ratio math in censor_ratio_insert.sql. Smoothing them one at a time via
    smooth_long_table.sql (instead of the old parallel-columns macro) gives
    each column its own correct per-geo bounds, rather than one shared/global
    date range applied to all five.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    smoothed_tables = {}
    for data_col in CONST.DATA_COLUMNS:
        to_table_name = f"smoothed_{data_col}_{source_timestamp_key}"
        pg_hook.run_template(
            sql=Path("include/sql/common/smooth_long_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": source_timestamp_key,
                "to_table_name": to_table_name,
                "value_col": data_col,
                "partition_cols": ["geo_value"],
                "agg": "sum",
                "null_fill": "zero",
                "window_days": 7,
                "min_required": 5,
                "index_cols": ["geo_value"],
            },
            context=context,
        )
        smoothed_tables[data_col] = to_table_name

    result_table_name = "summed_" + source_timestamp_key
    # denominator first so it leads the SELECT; any (time_value, geo_value) where
    # it's NULL is deleted downstream in censor_ratio_insert.sql anyway, so the
    # shared union-driven macro gives the same result as anchoring to it.
    tables = {"denominator": smoothed_tables["denominator"]}
    tables.update({col: table for col, table in smoothed_tables.items() if col != "denominator"})
    pg_hook.run_template(
        sql=Path("include/sql/common/join_smoothed_columns.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "to_table_name": result_table_name,
            "key_cols": ["time_value", "geo_value"],
            "tables": tables,
        },
        context=context,
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, result_table_name, step="summed")
    return result_table_name


@task
def create_long_table(source_timestamp_key, **context):
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    table_name = "long_" + source_timestamp_key
    pg_hook.run_template(
        sql=Path("include/sql/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": table_name,
            "columns": {
                "signal": "TEXT",
                "geo_type": "TEXT",
                "geo_value": "TEXT",
                "fill_method": "TEXT",
                "time_value": "DATE",
                "value": "DOUBLE PRECISION",
            },
            "overwrite": True,
        },
        context=context,
    )
    pg_hook.run_template(
        f"CREATE INDEX ON {CONST.PIPELINE_ID}.{table_name} (geo_type, signal, time_value);", params={}, context=context
    )
    return table_name


@task
def censor_ratio_and_insert(geo_level, source_timestamp_key, indicator_source, **context):
    """remove the entries which have fewer than CENSOR_THRESHOLD entries."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/claims/censor_ratio_insert.sql"),
        params={
            "pipeline_id": CONST.PIPELINE_ID,
            "source_table": "summed_" + geo_level + "_" + source_timestamp_key,
            "long_table": "long_" + source_timestamp_key,
            "censor_threshold": CONST.CENSOR_THRESHOLD,
            "unknown_signal_start_date": CONST.UNKNOWN_SIGNAL_START_DATE,
            "covid_includes_unknown_end_date": CONST.COVID_INCLUDES_UNKNOWN_END_DATE,
            "geo_level": geo_level,
            "indicator_source": indicator_source,
        },
        context=context,
    )
    # long_ table is shared/cumulative across all geo_level calls, so each call's
    # count reflects the running total after this geo's insert.
    log_rows(pg_hook, CONST.PIPELINE_ID, "long_" + source_timestamp_key, step=f"censored_{geo_level}")


def _scan_ftp_files(
    start_date: pendulum.DateTime, end_date: pendulum.DateTime, source_filter: str | None
) -> list[dict]:
    """Connect to FTP, scan for files in the date range, and return sorted file dicts.

    Chunked files sharing a source_timestamp_key are merged. Skips ignored files.
    """
    ssh_hook = SSHHook(ssh_conn_id=CONST.FTP_CONN_ID)
    paramiko_client = ssh_hook.get_conn()
    sftp_client = paramiko_client.open_sftp()
    sftp_client.chdir(CONST.FTP_ROOT_DIR)

    # Organize by source_timestamp_key so chunked files get merged.
    by_source_timestamp_key: dict[str, ClaimsFTPMetadata] = {}
    print(f"looking for files between {start_date} and {end_date}")
    for file_obj in sftp_client.listdir_attr():
        metadata = parse_claims_ftp_filename(file_obj)
        if metadata is None or not (start_date <= metadata.date < end_date):
            continue
        if file_obj.filename in CONST.IGNORED_FILES:
            print(f"skipping ignored file: {file_obj.filename}")
            continue
        print(metadata)
        if metadata.source_timestamp_key in by_source_timestamp_key:
            by_source_timestamp_key[metadata.source_timestamp_key].merge_chunks(metadata)
        else:
            by_source_timestamp_key[metadata.source_timestamp_key] = metadata

    if not by_source_timestamp_key:
        raise ValueError("No relevant data.")

    result = []
    for metadata in by_source_timestamp_key.values():
        if source_filter and source_filter not in metadata.source.lower():
            continue
        result.append(metadata.to_dict())

    result.sort(key=lambda d: d["date"])
    return result


@task(
    retries=4 * 60 // 5,
    retry_delay=pendulum.duration(minutes=5),
    retry_exponential_backoff=False,
)
def get_relevant_file_dicts(date_range: tuple[pendulum.DateTime, pendulum.DateTime], **context) -> list[dict]:
    """Discover FTP source files for this backfill run.

    Returns fully-annotated file dicts. All position-dependent flags
    (time_window_days, build_metadata_tables, finalize_versioning_with_indices) are set here.
    create_asset_events only adds init_versioning_with_indices and DAG-level params.
    """
    start_date, end_date = date_range
    source_filter = context["params"].get("source_filter", "both")
    # Because I can't set None as the default for a DAG param.
    if source_filter == "both":
        source_filter = None

    file_dicts = _scan_ftp_files(start_date, end_date, source_filter)

    if file_dicts:
        finalize_indices = context["params"].get("finalize_indices", True)
        apply_backfill_order_flags(
            file_dicts, context, source_key="source", date_key="date", finalize_indices=finalize_indices
        )

    return file_dicts
