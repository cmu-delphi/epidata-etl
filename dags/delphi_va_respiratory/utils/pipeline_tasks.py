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
from dags.common.pipeline.utils.wilson import wilson_interval

_PER_100K = 100_000

_SQL_DIR = Path("include/sql/va_respiratory")
_COMMON_SQL_DIR = Path("include/sql/common")

# Columns every INSERT targets; ci_lower/ci_upper are filled only by the rate+CI step.
_LONG_COLS = "signal, geo_type, geo_value, fill_method, time_value, value"


# Routes the two signals temporal_derivatives.sql emits to their two destinations.
_CUMULATIVE_ONLY = "signal ~ '_cumulative$'"
_DELTA_ONLY = f"signal ~ '{CONST.DELTA_SUFFIX}$'"


def _extract_sql(from_table: str, to_table: str, geo_res: str, fill_method: str, where: str) -> str:
    """Copy rows matching ``where`` into ``to_table``, stamping geo_type and fill_method."""
    return (
        f"INSERT INTO {to_table} ({_LONG_COLS})\n"
        f"SELECT signal, '{geo_res}' AS geo_type, geo_value, '{fill_method}' AS fill_method, time_value, value\n"
        f"FROM {from_table}\n"
        f"WHERE {where};"
    )


def _extract_complete_cumulative_sql(
    staging_table: str, long_table: str, from_table: str, crosswalk_pairs: str, from_code: str, geo_res: str
) -> str:
    """Insert zero-filled cumulative aggregates, skipping any (signal, date) where an expected
    child geo didn't report at all that day. A partial rollup would read as a real (misleadingly
    low) total, unlike a rate, which can absorb a missing contributor by just dropping it from the
    weighted average. So this only gates the cumulative extraction, not the delta one.

    A facility "reported" if it has a row in ``from_table`` at all, even with a NULL value
    (suppressed '< 11'). normalize_cases.sql/normalize_vaccines.sql inner-join the raw file, so a
    facility absent from that day's file has no row, not just a NULL one.
    """
    return f"""
INSERT INTO {long_table} ({_LONG_COLS})
SELECT signal, '{geo_res}' AS geo_type, geo_value, 'zero' AS fill_method, time_value, value
FROM {staging_table} s
WHERE {_CUMULATIVE_ONLY}
  AND NOT EXISTS (
      SELECT 1 FROM (
          SELECT d.signal, d.time_value, cw.to_val AS geo_value
          FROM {from_table} d
          JOIN {crosswalk_pairs} cw
            ON d.geo_value = cw.from_val
           AND cw.from_type = '{from_code}' AND cw.to_type = '{geo_res}'
          WHERE d.signal ~ '_cumulative$'
          GROUP BY d.signal, d.time_value, cw.to_val
          HAVING COUNT(DISTINCT d.geo_value) < (
              SELECT COUNT(DISTINCT from_val) FROM {crosswalk_pairs}
              WHERE from_type = '{from_code}' AND to_type = '{geo_res}' AND to_val = cw.to_val
          )
      ) incomplete
      WHERE incomplete.signal = s.signal
        AND incomplete.time_value = s.time_value
        AND incomplete.geo_value = s.geo_value
  );
"""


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
    the rest are geomapped with zero-fill. Delta keeps that zero-fill outright, but a cumulative
    aggregate is withheld entirely for a (signal, date) where an expected child geo didn't report
    at all. Everything runs in one transaction.
    """
    from_table = f"{CONST.PIPELINE_ID}.{from_table_name}"
    long_table = f"{CONST.PIPELINE_ID}.{long_table_name}"
    delta_table = f"{CONST.PIPELINE_ID}.{delta_table_name}"
    staging_table = f"{CONST.PIPELINE_ID}.{from_table_name}_geomap_staging"

    statements = []
    for geo_res in geos:
        if geo_res == from_code:
            statements.append(_extract_sql(from_table, long_table, geo_res, "source", _CUMULATIVE_ONLY))
            statements.append(_extract_sql(from_table, delta_table, geo_res, "source", _DELTA_ONLY))
            continue
        statements.append(
            run_geomap(
                pg_hook=pg_hook,
                context=context,
                source=CONST.PIPELINE_ID,
                rate_like=False,
                missing_fill_ave=False,
                from_table_name=from_table_name,
                to_table_name=f"{from_table_name}_geomap_staging",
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
            _extract_complete_cumulative_sql(
                staging_table, long_table, from_table, f"{crosswalk_table_name}_pairs", from_code, geo_res
            )
        )
        statements.append(_extract_sql(staging_table, delta_table, geo_res, "zero", _DELTA_ONLY))
        # Truncate after BOTH destinations have read the staging table.
        statements.append(f"TRUNCATE TABLE {staging_table};")

    # The planner underestimates the geo_value/crosswalk overlap and picks a slow nested loop, so
    # force a hash join. statement_timeout turns a runaway bad plan into a normal, retryable task
    # failure instead of an orphaned backend holding a run_queue slot. SET/RESET keeps both scoped
    # to this call, not the shared geomap SQL other pipelines use.
    pg_hook.run(
        "SET enable_nestloop = off;\nSET statement_timeout = '300s';\n"
        + "\n".join(statements)
        + "\nRESET enable_nestloop;\nRESET statement_timeout;"
    )


def run_make_acq_table(pg_hook: PostgresHookDelphi, long_table_name: str, acq_table_name: str) -> str:
    """Build the acquisition table: one value per (signal, geo, time), CI dropped.

    The acquisition schema carries a single ``value`` per signal, so ci_lower/ci_upper
    are dropped and the fill_method is folded into the signal name (_fz / _fa).
    """
    long_table = f"{CONST.PIPELINE_ID}.{long_table_name}"
    acq_table = f"{CONST.PIPELINE_ID}.{acq_table_name}"
    pg_hook.run(
        f"""
        DROP TABLE IF EXISTS {acq_table};
        CREATE TABLE {acq_table} AS
        SELECT time_value, geo_type, geo_value,
            signal || CASE
                          WHEN fill_method = 'source' THEN ''
                          WHEN fill_method = 'ave'    THEN '_fa'
                          WHEN fill_method = 'zero'   THEN '_fz'
                      END AS signal,
            value
        FROM {long_table};
        CREATE INDEX ON {acq_table} (geo_type, signal, time_value);
        """
    )
    return acq_table


@task
def make_acq_table(long_table_name: str, acq_table_name: str, **context) -> str:
    """Task wrapper for :func:`run_make_acq_table`."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    return run_make_acq_table(pg_hook, long_table_name, acq_table_name)


def _rate_and_ci(value, n):
    """(rate, ci_lower, ci_upper) per 100k, or all-None if value/n can't support one."""
    if n is None or n <= 0 or value is None:
        return None, None, None
    rate = value / n * _PER_100K
    wl, wh = wilson_interval(value, n)
    return rate, wl * _PER_100K, wh * _PER_100K


def run_rate_and_ci(
    pg_hook: PostgresHookDelphi,
    long_table_name: str,
    crosswalk_table_name: str,
) -> None:
    """Add the published rate signals and drop their redundant intermediates.

    Cases: *_cases_7dav -> *_cases_per_100k_7dav. Vaccines: every *_vaccines_..._cumulative
    (season for all three pathogens, plus RSV's lifetime) keeps its count and gains a parallel
    *_per_100k, the same _per_100k suffix cases use. Vaccines never publish an incidence signal,
    so take_7dav skips them. Rate = value / enrollees(geo) * 100k.
    """
    long_table = f"{CONST.PIPELINE_ID}.{long_table_name}"
    pop = {
        (gt, gv): float(p)
        for gt, gv, p in pg_hook.get_records(f"SELECT geo_type, geo_val, pop FROM {crosswalk_table_name}_geo_pop")
    }
    # Co-located facilities (Long Beach, New York Harbor) are assigned counties they share with
    # another facility, so those counties' enrollees land in _geo_pop twice for every aggregate geo
    # they roll up to. Each child's own _pairs population into a geo IS that excess, so subtract it
    # to leave one enrollee count per county. Facility-grain pop is per-facility and already correct
    colocated = tuple(CONST.COLOCATED_FACILITIES)
    if colocated:
        for gt, gv, excess in pg_hook.get_records(
            f"SELECT to_type, to_val, SUM(pop) FROM {crosswalk_table_name}_pairs "
            f"WHERE from_type = 'va_facility' AND from_val IN %s GROUP BY to_type, to_val",
            parameters=(colocated,),
        ):
            if (gt, gv) in pop:
                pop[(gt, gv)] -= float(excess)

    rows = pg_hook.get_records(
        f"SELECT signal, geo_type, geo_value, fill_method, time_value, value "
        f"FROM {long_table} WHERE signal ~ '_cases_7dav$' OR signal ~ '_vaccines_(season|lifetime)_cumulative$'"
    )

    inserts = []
    for signal, geo_type, geo_value, fill_method, time_value, value in rows:
        if signal.endswith("_cases_7dav"):
            new_signal = signal.replace("_cases_7dav", "_cases_per_100k_7dav")
        else:
            new_signal = signal + "_per_100k"
        rate, lo, hi = _rate_and_ci(value, pop.get((geo_type, geo_value)))
        inserts.append((new_signal, geo_type, geo_value, fill_method, time_value, rate, lo, hi))

    if inserts:
        pg_hook.insert_rows(
            table=long_table,
            rows=inserts,
            target_fields=[
                "signal",
                "geo_type",
                "geo_value",
                "fill_method",
                "time_value",
                "value",
                "ci_lower",
                "ci_upper",
            ],
            commit_every=1000,
        )
    pg_hook.run(
        f"DELETE FROM {long_table} WHERE signal ~ '_cases_7dav$' OR signal ~ '_vaccines_(season|lifetime)_7dav$'"
    )


@task
def normalize_and_ci(long_table_name: str, crosswalk_table_name: str, **context):
    """Task wrapper for :func:`run_rate_and_ci`."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    run_rate_and_ci(pg_hook, long_table_name, crosswalk_table_name)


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
            # fill_method matters: 'source' (passthrough) and 'zero' (aggregated) are distinct series.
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
    ordered, by report_ts_nominal), so by the time this run's stage_window executes, S3 may already
    hold a later upload from a run whose own nominal is newer. Picking that up would make this run's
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
