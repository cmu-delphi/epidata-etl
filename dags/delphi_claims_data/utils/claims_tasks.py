"""Tasks for the claims pipeline."""

from pathlib import Path

import pendulum
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.sdk import task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.asset.utils.data_loading import load_from_sftp_to_postgres
from dags.common.asset.utils.helper_functions import apply_backfill_order_flags
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.derived import fill_method_for_geo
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
            CONST.get_ftp_root_dir(),
            filename,
            table_name,
            mode=mode,
            schema_types=CONST.SOURCE_COLTYPES,
        )
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    log_rows(pg_hook, CONST.PIPELINE_ID, raw_table_name, step="raw_loaded")


@task(trigger_rule="none_failed_min_one_success")
def normalize_claims(raw_table_name, normalized_table_name, melted_table_name, report_date, **context):
    """Normalize both native geos (county, hrr) into one long-keyed table and melt it.

    The normalize SQL runs one grouped pass per geo level and UNION ALLs them
    into a single (geo_type, geo_value, time_value) by wide-columns table. The
    melt then produces the long (measure, value) rows every downstream step
    consumes. This always drops and recreates the target tables.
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

    Anchored on report_date, the same value normalize_claims formats, so replays
    are deterministic. A negative time_window_days (including the -1 default)
    keeps everything.
    """
    if time_window_days is None or time_window_days < 0:
        print("time_window_days is None or negative; skipping shrink (full history).")
        return
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    log_rows(pg_hook, CONST.PIPELINE_ID, melted_table_name, step="melted")
    pg_hook.run(
        f"DELETE FROM {CONST.PIPELINE_ID}.{melted_table_name} WHERE time_value < %s::date - make_interval(days => %s);",
        parameters=(report_date.format("YYYY-MM-DD"), time_window_days + CONST.WARMUP_DAYS),
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, melted_table_name, step="melted_shrunk")


@task(pool="postgres_pool")
def geomap_other_geos(melted_table_name, source_timestamp_key, crosswalk_table_name, **context):
    """Crosswalk-sum the unsmoothed county rows into every derived geo.

    Missing counties are imputed with the local average (see docs/DERIVED.md).

    The melted table is long, so one count-like run_geomap grouped by measure
    covers all five columns per target geo. The results append back into the
    melted table under their geo_type, ready for the single smoothing pass.
    Geomap must run before smoothing: the two do not commute, because the
    smoother censors on min_required.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

    for geo_res in CONST.OTHER_GEOS:
        staging_table = f"geomap_{geo_res}_{source_timestamp_key}"
        run_geomap(
            pg_hook=pg_hook,
            context=context,
            source=CONST.PIPELINE_ID,
            rate_like=False,
            missing_fill_ave=True,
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

    normalize_claims enforces that the five claim counts are present or absent
    together per (geo, date), so one shared scaffold serves all five columns.
    See docs/SMOOTHING.md at the repo root.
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
    call covers all eight geo levels. The censor SQL mutates the smoothed table
    in place: it deletes censored rows and adds the pct_ columns.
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
            "source_geos_sql": ", ".join(f"'{geo}'" for geo in CONST.SOURCE_GEOS),
        },
        context=context,
    )
    # Each geo must carry exactly one label: 'source' iff the source reports it.
    for geo_type, fill_method in pg_hook.get_records(
        f"SELECT DISTINCT geo_type, fill_method FROM {CONST.PIPELINE_ID}.{long_table_name}"
    ):
        if fill_method != fill_method_for_geo(geo_type, CONST.SOURCE_GEOS):
            raise ValueError(f"unexpected fill_method {fill_method!r} for geo_type {geo_type!r}")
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
    sftp_client.chdir(CONST.get_ftp_root_dir())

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

    result = []
    for metadata in by_source_timestamp_key.values():
        if source_filter and source_filter not in metadata.source.lower():
            continue
        result.append(metadata.to_dict())

    result.sort(key=lambda d: d["date"])
    return result


def _query_ingest_ledger(sources: list[str]) -> tuple[set[str], dict[str, set[tuple[int, int]]]]:
    """Return (loaded_keys, seen_months) from the versioning ledger.

    loaded_keys holds source_timestamp_keys with an ingest started
    (pipeline_runs) or enqueued and in-flight (run_queue, non-stale).
    seen_months holds, per source, the (year, month) wall-time pairs of recorded
    report_ts_nominal values, which seed monthly-snapshot windowing. See
    dags/delphi_claims_data/docs/ingest_dedupe.md for the sharp edges.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    loaded_keys: set[str] = set()
    seen_months: dict[str, set[tuple[int, int]]] = {source: set() for source in sources}

    def _table_exists(table: str) -> bool:
        row = pg_hook.get_first(f"SELECT to_regclass('versioning.{table}')")
        return row is not None and row[0] is not None

    if _table_exists("pipeline_runs"):
        rows = pg_hook.get_records(
            "SELECT version_table_name, raw_file_name, report_ts_nominal FROM versioning.pipeline_runs "
            "WHERE dag_name = %s AND version_table_name = ANY(%s)",
            parameters=(CONST.PIPELINE_ID, sources),
        )
        for source, key, ts in rows:
            loaded_keys.add(key)
            if ts is not None:
                seen_months[source].add((ts.year, ts.month))
    if _table_exists("run_queue"):
        rows = pg_hook.get_records(
            "SELECT queue_key FROM versioning.run_queue "
            "WHERE dag_id = %s AND source = ANY(%s) "
            f"AND created_at > NOW() - INTERVAL '{GLOBAL_CONST.STALE_QUEUE_ENTRY_HOURS} hours'",
            parameters=(CONST.PIPELINE_ID, sources),
        )
        loaded_keys.update(key for (key,) in rows)

    return loaded_keys, seen_months


def _resolve_source_filter(context) -> str | None:
    source_filter = context["params"].get("source_filter", "both")
    # DAG params can't default to None, so "both" means no filter.
    return None if source_filter == "both" else source_filter


@task(
    retries=3,
    retry_delay=pendulum.duration(minutes=5),
    retry_exponential_backoff=False,
)
def scan_ftp_files(date_range: tuple[pendulum.DateTime, pendulum.DateTime], source: str, **context) -> list[dict]:
    """Scan FTP for files in the regular DAG's lookback window.

    An empty result is normal, meaning nothing has been delivered yet today.
    The freshness_check task owns alerting on missing deliveries. The retries
    only cover transient SFTP errors.
    """
    start_date, end_date = date_range
    return _scan_ftp_files(start_date, end_date, source)


@task
def freshness_check(file_dicts: list[dict], source: str, **context):
    """Fail when a source has no scanned FTP file newer than freshness_max_age_days.

    Alerting lives here so scan_ftp_files and select_new_files can treat
    "nothing new" as a normal skip instead of an error. Only meaningful when the
    threshold is smaller than lookback_days. A source missing from the scan
    window entirely counts as stale.
    """
    max_age_days = context["params"]["freshness_max_age_days"]
    expected_sources = [source]
    cutoff = context["logical_date"] - pendulum.duration(days=max_age_days)

    newest: dict[str, pendulum.DateTime] = {}
    for file_dict in file_dicts:
        source, date = file_dict["source"], file_dict["date"]
        if source not in newest or date > newest[source]:
            newest[source] = date

    stale = {
        source: str(newest.get(source, "no file in scan window"))
        for source in expected_sources
        if source not in newest or newest[source] < cutoff
    }
    if stale:
        raise AirflowFailException(f"No FTP file newer than {max_age_days} days (cutoff {cutoff}) for: {stale}")
    print(f"freshness ok, newest file per source: {newest}")


@task
def select_new_files(file_dicts: list[dict], **context) -> list[dict]:
    """Filter scanned files to those not yet ingested, then set order flags.

    The skip_already_loaded dedupe checks the versioning ledger, meaning
    pipeline_runs (ingest started) plus run_queue (in-flight), so a run still
    processing yesterday's file is not re-emitted. Monthly-snapshot windowing is
    judged against ledger history rather than this run's file list, so a
    one-file daily run is windowed unless it really is the first drop of its
    calendar month.
    """
    params = context["params"]
    seen_months = None
    if params.get("skip_already_loaded", False) and file_dicts:
        sources = sorted({d["source"] for d in file_dicts})
        loaded_keys, seen_months = _query_ingest_ledger(sources)
        skipped = [d["source_timestamp_key"] for d in file_dicts if d["source_timestamp_key"] in loaded_keys]
        if skipped:
            print(f"skipping already loaded or in-flight deliveries: {skipped}")
        file_dicts = [d for d in file_dicts if d["source_timestamp_key"] not in loaded_keys]

    if not file_dicts:
        raise AirflowSkipException("No new files to ingest.")

    apply_backfill_order_flags(
        file_dicts,
        context,
        source_key="source",
        date_key="date",
        finalize_indices=params.get("finalize_indices", True),
        first_entry_full_scan=False,
        seen_months=seen_months,
    )
    return file_dicts


@task(
    retries=4 * 60 // 5,
    retry_delay=pendulum.duration(minutes=5),
    retry_exponential_backoff=False,
)
def get_relevant_file_dicts(date_range: tuple[pendulum.DateTime, pendulum.DateTime], **context) -> list[dict]:
    """Discover FTP source files for a backfill run.

    Returns fully-annotated file dicts. This task sets all position-dependent
    flags (time_window_days, finalize_versioning_with_indices), grouped per
    source, so only the last file per inpatient/outpatient builds indices.
    create_asset_events only
    adds init_versioning_with_indices and DAG-level params.

    With skip_already_loaded on, files already in the versioning ledger are
    dropped, so the backfill date range doesn't need exact edges.
    """
    start_date, end_date = date_range

    file_dicts = _scan_ftp_files(start_date, end_date, _resolve_source_filter(context))
    if not file_dicts:
        raise ValueError("No relevant data.")

    if context["params"].get("skip_already_loaded", False):
        sources = sorted({d["source"] for d in file_dicts})
        loaded_keys, _ = _query_ingest_ledger(sources)
        file_dicts = [d for d in file_dicts if d["source_timestamp_key"] not in loaded_keys]
        if not file_dicts:
            raise AirflowSkipException("All files in range already loaded or in-flight.")

    finalize_indices = context["params"].get("finalize_indices", True)
    apply_backfill_order_flags(
        file_dicts, context, source_key="source", date_key="date", finalize_indices=finalize_indices
    )

    return file_dicts
