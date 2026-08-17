"""tasks for delphi_claims_data"""

from pathlib import Path

import pendulum
from airflow.sdk.exceptions import AirflowFailException
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.asset.utils.data_loading import load_from_sftp_to_postgres
from dags.common.asset.utils.helper_functions import apply_backfill_order_flags
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.helper_functions import log_rows
from dags.delphi_claims_data.utils.claims_utils import ClaimsFTPMetadata, parse_claims_ftp_filename


@task
def load_ftp_data_into_postgres(raw_table_name, filenames):
    """Load this run's FTP file(s) into the raw table.

    A delivery can be chunked into multiple files sharing one
    source_timestamp_key; the first chunk drop-creates and the rest append.
    """
    table_name = f"{CONST.PIPELINE_ID}.{raw_table_name}"
    for i, filename in enumerate(filenames):
        mode = "drop-create" if i == 0 else "append"
        print(f"Loading file {filename} into table {table_name} with mode={mode}")
        load_from_sftp_to_postgres(
            CONST.FTP_CONN_ID,
            GLOBAL_CONST.PG_CONN_ID,
            CONST.FTP_ROOT_DIR,
            filename,
            table_name,
            mode=mode,
            schema_types=CONST.SOURCE_COLTYPES,
        )
    # load_from_sftp_to_postgres is a shared helper we don't modify, so log the
    # raw table's count here, right after the last write to it.
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    log_rows(pg_hook, CONST.PIPELINE_ID, raw_table_name, step="raw_loaded")


@task(trigger_rule="none_failed_min_one_success")
def normalize_claims(raw_table_name, normalized_table_name, melted_table_name, report_date, **context):
    """Normalize both native geos (county, hrr) into one long-keyed table and melt it.

    The normalize SQL runs one grouped pass per geo level and UNION ALLs them
    into a single (geo_type, geo_value, time_value) x wide-columns table; the
    melt then produces the long (measure, value) rows every downstream step
    consumes. Note that this WILL always destroy the target tables.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/claims/normalize_claims.sql"),
        params={
            "dag_id": CONST.PIPELINE_ID,
            "from_table_name": raw_table_name,
            "to_table_name": normalized_table_name,
            "data_columns": CONST.DATA_COLUMNS,
            "current_date": report_date.format("YYYY-MM-DD"),
            "geo_levels": CONST.GEO_LEVEL_COLUMNS,
            "data_start_date": CONST.DATA_START_DATE,
        },
        context=context,
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, normalized_table_name, step="normalized")
    # go no further if there are rows that are partially missing data
    partial_rows = pg_hook.get_records(
        f"""
    SELECT count(*) FROM {CONST.PIPELINE_ID}.{raw_table_name} WHERE
    denominator IS NULL OR flu1 IS NULL OR covid_like IS NULL OR flu_like IS NULL OR mixed IS NULL;
    """
    )
    if partial_rows[0][0] > 0:
        print("There are rows with partial values. These need to be handled separately or fully excluded.")
        raise AirflowFailException()

    pg_hook.run_template(
        sql=Path("include/sql/common/melt_wide_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": normalized_table_name,
            "to_table_name": melted_table_name,
            "id_cols": ["geo_type", "geo_value", "time_value"],
            "value_cols": CONST.DATA_COLUMNS,
        },
        context=context,
    )


@task(pool="postgres_pool")
def shrink_melted_table(melted_table_name, report_date, time_window_days, **context):
    """Narrow the melted table to the versioning scan window plus smoothing warmup.

    Anchored on report_date (same object normalize_claims formats) so replays
    are deterministic. time_window_days < 0 (including the -1 default) keeps
    everything.
    """
    if time_window_days is None or time_window_days < 0:
        print("time_window_days is None or negative; skipping shrink (full history).")
        return
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    log_rows(pg_hook, CONST.PIPELINE_ID, melted_table_name, step="melted")
    pg_hook.run(
        f"DELETE FROM {CONST.PIPELINE_ID}.{melted_table_name} "
        f"WHERE time_value < %s::date - make_interval(days => %s);",
        parameters=(report_date.format("YYYY-MM-DD"), time_window_days + CONST.WARMUP_DAYS),
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, melted_table_name, step="melted_shrunk")


@task(pool="postgres_pool")
def geomap_other_geos(melted_table_name, source_timestamp_key, crosswalk_table_name, **context):
    """Crosswalk-sum the unsmoothed county rows into every derived geo.

    The melted table is long, so one count-like run_geomap grouped by measure
    covers all five columns per target geo; the results append back into the
    melted table under their geo_type, ready for the single smoothing pass.
    Geomapping the raw (unsmoothed) counts and smoothing afterward preserves
    the original per-geo pipeline's order of operations.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

    for geo_res in CONST.OTHER_GEOS:
        staging_table = f"geomap_{geo_res}_{source_timestamp_key}"
        run_geomap(
            pg_hook=pg_hook,
            context=context,
            source=CONST.PIPELINE_ID,
            rate_like=False,
            missing_fill_ave=False,
            from_table_name=melted_table_name,
            to_table_name=staging_table,
            from_code="county",
            to_code=geo_res,
            data_col="value",
            data_col_to="value",
            group_by_cols=["time_value", "measure"],
            crosswalk_table_name=crosswalk_table_name,
            filter_conditions="data_table.geo_type = 'county'",
            from_geo_col="geo_value",
        )

        pg_hook.run(
            f"""
            INSERT INTO {CONST.PIPELINE_ID}.{melted_table_name} (geo_type, geo_value, time_value, measure, value)
            SELECT '{geo_res}', geo_value, time_value, measure, value
            FROM {CONST.PIPELINE_ID}.{staging_table};
            """
        )


@task
def calc_seven_day_sum(melted_table_name, pivoted_table_name, smoothed_table_name, **context):
    """Pivot the geomapped long table back wide, then smooth all five columns at once.

    The five claim counts are present or absent together per (geo, date) --
    normalize_claims enforces this -- so one shared scaffold serves all five
    columns (see docs/SMOOTHING.md).
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/common/pivot_long_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": melted_table_name,
            "to_table_name": pivoted_table_name,
            "id_cols": ["geo_type", "geo_value", "time_value"],
            "measures": CONST.DATA_COLUMNS,
        },
        context=context,
    )
    pg_hook.run_template(
        sql=Path("include/sql/common/smooth_long_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": pivoted_table_name,
            "to_table_name": smoothed_table_name,
            "value_cols": CONST.DATA_COLUMNS,
            "partition_cols": ["geo_type", "geo_value"],
            "agg": "sum",
            "null_fill": "zero",
            "window_periods": CONST.SMOOTHING_WINDOW_DAYS,
            "min_required": 5,
        },
        context=context,
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, smoothed_table_name, step="summed")


@task
def create_long_table(long_table_name, **context):
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": long_table_name,
            "columns": CONST.LONG_TABLE_COLUMN_TYPES,
            "overwrite": True,
        },
        context=context,
    )
    pg_hook.run_template(
        f"CREATE INDEX ON {CONST.PIPELINE_ID}.{long_table_name} (geo_type, signal, time_value);",
        params={},
        context=context,
    )


@task
def censor_ratio_and_insert(smoothed_table_name, long_table_name, indicator_source, **context):
    """Censor, ratio and insert straight off the smoothed wide table.

    The wide smoother output is already row-aligned for the ratio math, and one
    call covers all eight geo levels. Note that the censor SQL mutates the
    smoothed table in place (deletes censored rows, adds pct_ columns).
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/claims/censor_ratio_insert.sql"),
        params={
            "pipeline_id": CONST.PIPELINE_ID,
            "source_table": smoothed_table_name,
            "long_table": long_table_name,
            "censor_threshold": CONST.CENSOR_THRESHOLD,
            "unknown_signal_start_date": CONST.UNKNOWN_SIGNAL_START_DATE,
            "covid_includes_unknown_end_date": CONST.COVID_INCLUDES_UNKNOWN_END_DATE,
            "indicator_source": indicator_source,
        },
        context=context,
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step="censored")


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
    """Discover FTP source files for this run (shared by the regular and backfill asset DAGs).

    Returns fully-annotated file dicts. All position-dependent flags
    (time_window_days, build_metadata_tables, finalize_versioning_with_indices) are set here,
    grouped per source — so only the last file per inpatient/outpatient builds metadata
    tables and refreshes _latest, even on regular daily runs.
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
