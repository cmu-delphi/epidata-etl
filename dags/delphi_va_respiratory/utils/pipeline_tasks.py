"""Pipeline (asset-consumer) tasks for delphi_va_respiratory."""

import re
from datetime import datetime
from pathlib import Path

import pendulum
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_va_respiratory.utils.constants as CONST
from dags.common.asset.utils.helper_functions import S3FileMetadata, get_s3_all_files_metadata
from dags.common.core.queue_ts import nominal_ts_from_key, queue_ts_from_key
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.helper_functions import get_asset_metadata, print_asset_metadata, resolve_config_bundle

_SQL_DIR = Path("include/sql/va_respiratory")
_COMMON_SQL_DIR = Path("include/sql/common")

# Columns every INSERT targets; ci_lower/ci_upper are filled only by the rate+CI step.
_LONG_COLS = "signal, geo_type, geo_value, fill_method, time_value, value"


def resolve_run_config(source: str, context: dict) -> dict:
    """Asset-event metadata plus this run's dates and temp-table names, for either pipeline.

    Keys are va_respiratory_{source}/{upload date}/{reference date}_{stamp}.csv.gz, so the reference date
    arrives in the event's `metadata` field. Vaccinations use only the normalized and long tables.
    """
    asset = CONST.ASSETS[source]
    triggering_asset_events = context["triggering_asset_events"]
    # Zero events means the DAG was triggered without an asset event (e.g. a manual/direct
    # trigger). There's nothing to process, and print/get would index an empty list.
    if len(triggering_asset_events[asset]) == 0:
        raise AirflowSkipException("No triggering asset events (manual trigger?); nothing to process.")
    print_asset_metadata(triggering_asset_events, asset)
    asset_metadata = get_asset_metadata(triggering_asset_events, asset)

    # The asset DAG's emit task carries outlets=[asset], so Airflow fires an asset event even on a
    # no-op run that found no changed files (extra={}). That's "nothing new", not an error.
    if not asset_metadata or asset_metadata.get("filename") is None:
        raise AirflowSkipException("Asset event carried no filename (no new data); nothing to process.")

    source_date = asset_metadata.get("metadata")
    if source_date is None:
        raise AirflowFailException("Expected the reference date ('metadata') in asset metadata.")
    time_value = datetime.strptime(source_date, "%Y%m%d").strftime("%Y-%m-%d")
    # Earliest sibling of a merged same-issue event; a single-file event's own reference date.
    window_start_source_date = asset_metadata.get("window_start_source_date", source_date)
    window_start_time_value = datetime.strptime(window_start_source_date, "%Y%m%d").strftime("%Y-%m-%d")
    file_ts = re.search(r"(\d{8}T\d{6})", asset_metadata["filename"]).group(1).lower()

    overwrite_flag = asset_metadata.get("overwrite_flag", False) or CONST.RUNTIME_ENVIRONMENT == "local"
    versioning_config = resolve_config_bundle(GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, asset, context)
    # run_id token makes the suffix unique per run, so replayed events for the same file get
    # isolated tables instead of clobbering each other.
    run_token = re.sub(r"\W+", "", context["run_id"])[-12:]
    run_suffix = f"{source_date}_{file_ts}_{run_token}"
    # The run token already makes every name unique within the shared work schema.
    return {
        **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
        "file_ts": file_ts,
        "time_value": time_value,
        "window_start_time_value": window_start_time_value,
        # Versions on the upload stamp, VA's release (docs/REPORT_TIME.md).
        "report_ts_nominal": nominal_ts_from_key(asset_metadata["filename"]),
        # The same stamp bounds which S3 files this run may read.
        "upload_ts": queue_ts_from_key(asset_metadata["filename"]),
        "normalized_table_name": f"normalized_{run_suffix}",
        "derived_table_name": f"derived_{run_suffix}",
        "delta_table_name": f"delta_{run_suffix}",
        "smoothed_table_name": f"smoothed_{run_suffix}",
        "long_table_name": f"{CONST.LONG_TABLE_NAME}_{run_suffix}",
        "temp_table_pattern": f"%{run_suffix}",
        "overwrite_flag": overwrite_flag,
        "versioning_config": versioning_config,
    }


def run_va_geomapping(
    pg_hook: PostgresHookDelphi,
    context: dict,
    from_table_name: str,
    long_table_name: str,
    from_code: str,
    geos: list[str],
    crosswalk_table_name: str,
    delta_table_name: str | None = None,
) -> None:
    """Aggregate counts from ``from_code`` up to each published geo, splitting the two signals.

    Counts sum, and the VA-enrollee crosswalk makes each facility's split enrollee-weighted. A geo
    that is already the source grain (state for vaccines) passes through as fill_method='source';
    the rest are geomapped with ave fill (a missing child takes the enrollee-weighted average of
    those that reported). Cumulative aggregates are rounded to whole counts and withheld for a
    (signal, date) where an expected child geo didn't report at all; delta keeps the ave fill
    outright (see extract_geo.sql). Without a delta_table_name (vaccinations publish cumulative
    only) just the cumulative rows are extracted. Everything runs in one transaction.
    """
    staging_table_name = f"{from_table_name}_geomap_staging"

    statements = []
    for geo_res in geos:
        if geo_res != from_code:
            statements.append(
                run_geomap(
                    pg_hook=pg_hook,
                    context=context,
                    source=CONST.PIPELINE_ID,
                    rate_like=False,
                    missing_fill_ave=True,
                    from_table_name=from_table_name,
                    to_table_name=staging_table_name,
                    from_code=from_code,
                    to_code=geo_res,
                    data_col="value",
                    group_by_cols=["time_value", "signal"],
                    crosswalk_table_name=crosswalk_table_name,
                    from_geo_col="geo_value",
                    return_sql=True,
                )
            )
        statements.append(
            pg_hook.render_sql(
                sql=_SQL_DIR / "extract_geo.sql",
                params={
                    "source": CONST.PIPELINE_ID,
                    "from_table_name": from_table_name,
                    "staging_table_name": staging_table_name,
                    "long_table_name": long_table_name,
                    "delta_table_name": delta_table_name,
                    "crosswalk_table_name": crosswalk_table_name,
                    "from_code": from_code,
                    "geo_res": geo_res,
                    "delta_suffix": CONST.DELTA_SUFFIX,
                },
                context=context,
            )
        )

    # The planner underestimates the geo_value/crosswalk overlap and picks a slow nested loop, so
    # force a hash join. statement_timeout turns a runaway bad plan into a normal, retryable task
    # failure instead of an orphaned backend holding a run_queue slot. SET/RESET keeps both scoped
    # to this call, not the shared geomap SQL other pipelines use.
    pg_hook.run(
        "SET enable_nestloop = off;\nSET statement_timeout = '300s';\n"
        + "\n".join(statements)
        + "\nRESET enable_nestloop;\nRESET statement_timeout;"
    )


def run_rate_and_ci(
    pg_hook: PostgresHookDelphi,
    context: dict,
    long_table_name: str,
    crosswalk_table_name: str,
) -> None:
    """Add the published per-100k rate signals (with Wilson CI) and drop their intermediates."""
    pg_hook.run_template(
        sql=_SQL_DIR / "rate_and_ci.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "long_table_name": long_table_name,
            "crosswalk_table_name": crosswalk_table_name,
            "colocated": list(CONST.COLOCATED_FACILITIES),
        },
        context=context,
    )


@task
def normalize_and_ci(long_table_name: str, crosswalk_table_name: str, **context):
    """Task wrapper for :func:`run_rate_and_ci`."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    run_rate_and_ci(pg_hook, context, long_table_name, crosswalk_table_name)


def run_temporal_derivatives(
    pg_hook: PostgresHookDelphi, context: dict, from_table_name: str, to_table_name: str
) -> None:
    """Turn the staged cumulative window into cumulative + daily-delta rows at source grain."""
    pg_hook.run_template(
        sql=_SQL_DIR / "temporal_derivatives.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": to_table_name,
            "delta_suffix": CONST.DELTA_SUFFIX,
            "publish_deflated_cumulative": CONST.PUBLISH_DEFLATED_CUMULATIVE,
        },
        context=context,
    )


@task
def temporal_derivatives(from_table_name: str, to_table_name: str, **context):
    """Task wrapper for :func:`run_temporal_derivatives`."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    run_temporal_derivatives(pg_hook, context, from_table_name, to_table_name)


def run_take_7dav(
    pg_hook: PostgresHookDelphi,
    context: dict,
    delta_table_name: str,
    smoothed_table_name: str,
    long_table_name: str,
) -> None:
    """Smooth the daily delta into the published ``*_7dav`` rows (cases only).

    The delta lives in its own table, so the shared trailing-window smoother can run over it
    untouched. The result is renamed ``_delta`` -> ``_7dav`` on the way into the long table, where
    it cannot collide with the cumulative rows already there.
    """
    pg_hook.run_template(
        sql=_COMMON_SQL_DIR / "smooth_long_table.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": delta_table_name,
            "to_table_name": smoothed_table_name,
            # fill_method matters: 'source' (passthrough) and 'ave' (aggregated) are distinct series.
            "partition_cols": ["signal", "geo_type", "geo_value", "fill_method"],
            "value_col": "value",
            "agg": "avg",
            # AVG over the present days -- an unbiased daily rate. 'zero' would divide by a fixed
            # window length and understate.
            "null_fill": "null",
            "window_periods": CONST.SMOOTHING_WINDOW_DAYS,
            "min_required": CONST.SMOOTHING_MIN_REQUIRED,
            "index_cols": ["signal", "geo_type", "geo_value", "time_value"],
        },
        context=context,
    )
    pg_hook.run(
        f"INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} ({_LONG_COLS})\n"
        f"SELECT regexp_replace(signal, '{CONST.DELTA_SUFFIX}$', '{CONST.SMOOTHED_SUFFIX}'),\n"
        f"       geo_type, geo_value, fill_method, time_value, value\n"
        f"FROM {CONST.PIPELINE_ID}.{smoothed_table_name}\n"
        f"WHERE value IS NOT NULL;"
    )


@task(pool="postgres_pool")
def smooth_and_trim(
    delta_table_name: str,
    smoothed_table_name: str,
    long_table_name: str,
    window_start_time_value: str,
    **context,
):
    """Smooth the delta into the *_7dav rows, then drop the warmup rows (cases only).

    One task, since the trim only exists to drop what the smoothing window needed.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    run_take_7dav(pg_hook, context, delta_table_name, smoothed_table_name, long_table_name)
    run_trim_to_publish_window(pg_hook, long_table_name, window_start_time_value)


def run_trim_to_publish_window(pg_hook: PostgresHookDelphi, long_table_name: str, window_start_time_value: str) -> None:
    """Drop the warmup rows the staged window needed as smoothing inputs but does not publish.

    Their own smoothing windows are truncated, and republishing them would make each time_value
    revise itself as the window slid past. window_start_time_value is the earliest reference date
    the run covers (equal to the anchor for a single-file run, earlier for a merged same-issue run).
    """
    pg_hook.run(
        f"DELETE FROM {CONST.PIPELINE_ID}.{long_table_name} "
        f"WHERE time_value < '{window_start_time_value}'::date - INTERVAL '{CONST.PUBLISH_WINDOW_DAYS} days';"
    )


@task
def create_run_tables(long_table_name: str, overwrite: bool, delta_table_name: str | None = None, **context):
    """Create this run's long table, and the cases delta table, in one task."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    tables = [(long_table_name, overwrite)] + ([(delta_table_name, True)] if delta_table_name else [])
    for table_name, table_overwrite in tables:
        pg_hook.run_template(
            sql=_COMMON_SQL_DIR / "create_and_overwrite_tables.sql",
            params={
                "source": CONST.PIPELINE_ID,
                "table_name": table_name,
                "columns": CONST.LONG_TABLE_COLUMN_TYPES,
                "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
                "overwrite": table_overwrite,
            },
            context=context,
        )


@task(pool="postgres_pool", retries=3, retry_delay=pendulum.duration(minutes=2))
def va_geomapping(
    from_table_name: str,
    long_table_name: str,
    from_code: str,
    geos: list[str],
    crosswalk_table_name: str,
    delta_table_name: str | None = None,
    **context,
):
    """Task wrapper for :func:`run_va_geomapping`."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    run_va_geomapping(
        pg_hook=pg_hook,
        context=context,
        from_table_name=from_table_name,
        long_table_name=long_table_name,
        delta_table_name=delta_table_name,
        from_code=from_code,
        geos=geos,
        crosswalk_table_name=crosswalk_table_name,
    )


def run_normalize_one(
    pg_hook: PostgresHookDelphi,
    context: dict,
    source: str,
    from_table_name: str,
    to_table_name: str,
    time_value: str,
) -> None:
    """Append one raw file's rows to the normalized table, dispatching on the source."""
    if source == CONST.CASES:
        sql, extra = (
            "normalize_cases.sql",
            {"pathogen_pairs": list(CONST.PATHOGENS.items())},
        )
    elif source == CONST.VACCINATIONS:
        sql, extra = (
            "normalize_vaccines.sql",
            {
                "vaccine_pairs": list(CONST.VACCINES.items()),
                "drop_codes": CONST.DROP_STATE_CODES,
            },
        )
    else:
        raise ValueError(f"Unknown VA source {source!r}.")
    pg_hook.run_template(
        sql=_SQL_DIR / sql,
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": to_table_name,
            "time_value": time_value,
            "censored_value": CONST.CENSORED_VALUE,
            **extra,
        },
        context=context,
    )


def select_window_files(
    files: list[S3FileMetadata],
    anchor_time_value: str,
    back: int,
    forward: int,
    as_of: str,
    window_start_time_value: str | None = None,
) -> list[S3FileMetadata]:
    """The newest upload per reference date in ``[window_start - back, anchor + forward]`` as of
    ``as_of``, date-ascending.

    Concurrent runs execute in no particular order (only the final versioning write is
    ordered, by upload time), so by the time this run's stage_window executes, S3 may already
    hold a later upload from a run whose own upload is newer. Picking that up would make this run's
    output depend on information from the future relative to its own issue time. ``as_of`` excludes it.
    """
    anchor = pendulum.parse(anchor_time_value)
    window_start = pendulum.parse(window_start_time_value) if window_start_time_value else anchor
    lo, hi = window_start.subtract(days=back).date(), anchor.add(days=forward).date()
    cutoff = pendulum.parse(as_of, tz="UTC")

    latest: dict[str, S3FileMetadata] = {}
    for f in files:
        # f.metadata is the reference date; f.source_date is the upload-date folder.
        if not lo <= pendulum.from_format(f.metadata, "YYYYMMDD").date() <= hi:
            continue
        if f.delphi_ts > cutoff:
            continue
        seen = latest.get(f.metadata)
        if seen is None or f.delphi_ts > seen.delphi_ts:
            latest[f.metadata] = f
    return [latest[key] for key in sorted(latest)]


def run_stage_window(
    pg_hook: PostgresHookDelphi,
    context: dict,
    source: str,
    normalized_table_name: str,
    window: list[S3FileMetadata],
) -> None:
    """Load each staged file through a scratch table into one multi-date normalized table."""
    scratch = f"{normalized_table_name}_raw"
    pg_hook.run_template(
        sql=_COMMON_SQL_DIR / "create_and_overwrite_tables.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": normalized_table_name,
            "columns": CONST.NORMALIZED_TABLE_COLUMN_TYPES,
            "overwrite": True,
        },
        context=context,
    )
    for f in window:
        pg_hook.write_s3_file_to_postgres(
            aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
            s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
            s3_key=f.filename,
            postgres_table_name=f"{CONST.PIPELINE_ID}.{scratch}",
            schema_types=None,
            mode="drop-create",  # so one scratch table can be reused for every file
        )
        run_normalize_one(
            pg_hook,
            context,
            source,
            scratch,
            normalized_table_name,
            pendulum.from_format(f.metadata, "YYYYMMDD").to_date_string(),
        )
    pg_hook.run(f"DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{scratch};")


@task(pool="postgres_pool", retries=3, retry_delay=pendulum.duration(minutes=2))
def stage_window(
    source: str,
    normalized_table_name: str,
    anchor_time_value: str,
    as_of: str,
    window_start_time_value: str | None = None,
    warmup_days: int = CONST.WARMUP_DAYS,
    forward_days: int = CONST.FORWARD_DAYS,
    **context,
) -> list[str]:
    """Stage the window of raw files this run derives from, and normalize them into one table.

    The defaults are the cases window (differencing + smoothing need warmup and forward days);
    vaccinations publish cumulative only and stage just their own dates (0, 0).
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    files = get_s3_all_files_metadata(
        GLOBAL_CONST.AWS_CONN_ID,
        GLOBAL_CONST.AWS_S3_BUCKET,
        CONST.S3_PREFIXES[source],
        file_suffix=".csv.gz",
    )
    window = select_window_files(files, anchor_time_value, warmup_days, forward_days, as_of, window_start_time_value)
    if not window:
        raise AirflowFailException(
            f"No VA {source} files in S3 for the window around {anchor_time_value}; "
            "expected at least the triggering file."
        )
    run_stage_window(pg_hook, context, source, normalized_table_name, window)
    return [f.filename for f in window]
