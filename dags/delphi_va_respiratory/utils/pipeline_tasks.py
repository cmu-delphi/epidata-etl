"""Pipeline (asset-consumer) tasks for delphi_va_respiratory."""

from pathlib import Path

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_va_respiratory.utils.constants as CONST
from dags.common.asset.utils.helper_functions import S3FileMetadata, get_s3_all_files_metadata
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap

_SQL_DIR = Path("include/sql/va_respiratory")
_COMMON_SQL_DIR = Path("include/sql/common")

# Columns every INSERT targets; ci_lower/ci_upper are filled only by the rate+CI step.
_LONG_COLS = "signal, geo_type, geo_value, fill_method, time_value, value"


def run_va_geomapping(
    pg_hook: PostgresHookDelphi,
    context: dict,
    from_table_name: str,
    long_table_name: str,
    delta_table_name: str,
    from_code: str,
    geos: list[str],
    crosswalk_table_name: str,
) -> None:
    """Aggregate counts from ``from_code`` up to each published geo, splitting the two signals.

    Counts sum, and the VA-enrollee crosswalk makes each facility's split enrollee-weighted. A geo
    that is already the source grain (state for vaccines) passes through as fill_method='source';
    the rest are geomapped with ave fill (a missing child takes the enrollee-weighted average of
    those that reported). Cumulative aggregates are rounded to whole counts and withheld for a
    (signal, date) where an expected child geo didn't report at all; delta keeps the ave fill
    outright (see extract_geo.sql). Everything runs in one transaction.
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
    table_prefix: str,
) -> None:
    """Smooth the daily delta into the published ``*_7dav`` rows.

    The delta lives in its own table, so the shared trailing-window smoother can run over it
    untouched. The result is renamed ``_delta`` -> ``_7dav`` on the way into the long table, where
    it cannot collide with the cumulative rows already there.
    """
    if table_prefix != "cases":
        return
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
def take_7dav(delta_table_name: str, smoothed_table_name: str, long_table_name: str, table_prefix: str, **context):
    """Task wrapper for :func:`run_take_7dav`."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    run_take_7dav(pg_hook, context, delta_table_name, smoothed_table_name, long_table_name, table_prefix)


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
def trim_to_publish_window(long_table_name: str, anchor_time_value: str, **context):
    """Task wrapper for :func:`run_trim_to_publish_window`. anchor_time_value is the window start."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    run_trim_to_publish_window(pg_hook, long_table_name, anchor_time_value)


@task(pool="postgres_pool", retries=3, retry_delay=pendulum.duration(minutes=2))
def va_geomapping(
    from_table_name: str,
    long_table_name: str,
    delta_table_name: str,
    from_code: str,
    geos: list[str],
    crosswalk_table_name: str,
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
    table_prefix: str,
    from_table_name: str,
    to_table_name: str,
    time_value: str,
) -> None:
    """Append one raw file's rows to the normalized table, dispatching on data type."""
    if table_prefix == "cases":
        sql, extra = (
            "normalize_cases.sql",
            {"pathogen_pairs": list(CONST.PATHOGENS.items())},
        )
    elif table_prefix == "vaccines":
        sql, extra = (
            "normalize_vaccines.sql",
            {
                "vaccine_pairs": list(CONST.VACCINES.items()),
                "drop_codes": CONST.DROP_STATE_CODES,
            },
        )
    else:
        raise ValueError(f"Unknown table_prefix {table_prefix!r}; expected 'cases' or 'vaccines'.")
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
        if not lo <= pendulum.from_format(f.source_date, "YYYYMMDD").date() <= hi:
            continue
        if f.delphi_ts > cutoff:
            continue
        seen = latest.get(f.source_date)
        if seen is None or f.delphi_ts > seen.delphi_ts:
            latest[f.source_date] = f
    return [latest[key] for key in sorted(latest)]


def run_stage_window(
    pg_hook: PostgresHookDelphi,
    context: dict,
    table_prefix: str,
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
            table_prefix,
            scratch,
            normalized_table_name,
            pendulum.from_format(f.source_date, "YYYYMMDD").to_date_string(),
        )
    pg_hook.run(f"DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{scratch};")


@task(pool="postgres_pool", retries=3, retry_delay=pendulum.duration(minutes=2))
def stage_window(
    table_prefix: str,
    normalized_table_name: str,
    anchor_time_value: str,
    as_of: str,
    window_start_time_value: str | None = None,
    **context,
) -> list[str]:
    """Stage the window of raw files this run derives from, and normalize them into one table."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    files = get_s3_all_files_metadata(
        GLOBAL_CONST.AWS_CONN_ID,
        GLOBAL_CONST.AWS_S3_BUCKET,
        CONST.PIPELINE_ID,
        metadata_prefix=table_prefix,
        file_suffix=".csv.gz",
    )
    window = select_window_files(
        files, anchor_time_value, CONST.WARMUP_DAYS, CONST.FORWARD_DAYS, as_of, window_start_time_value
    )
    if not window:
        raise AirflowFailException(
            f"No {table_prefix} files in S3 for the window around {anchor_time_value}; "
            "expected at least the triggering file."
        )
    run_stage_window(pg_hook, context, table_prefix, normalized_table_name, window)
    return [f.filename for f in window]
