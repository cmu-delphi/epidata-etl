"""Per-drop attribution check: did the vendor move encounters between zips?

Each drop is fingerprinted as encounters per (zip, encountertype) over fixed,
fully mature reference windows, stored in `nickel.drop_fingerprints`, and
compared with the nearest accepted drop on the latest window both carry. A drop
whose encounter mass sits in different zips than that baseline fails the run
before anything is normalized, and does not become a baseline itself until it
is accepted. See docs/README.md § Drop fingerprint.
"""

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from airflow.sdk import Variable, task
from airflow.sdk.exceptions import AirflowSkipException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

Fingerprint = Mapping[tuple[str, str], float]


@dataclass(frozen=True)
class AttributionDrift:
    """How far two drops' zip attributions are apart on one window."""

    mass_moved: float  # sum |a - b| over the mean total: 0 = identical, 2 = disjoint
    total_before: float
    total_after: float
    zips_before: int
    zips_after: int

    @property
    def total_ratio(self) -> float:
        return self.total_after / self.total_before if self.total_before else float("inf")


def _quarter_bounds(year: int, quarter: int) -> tuple[date, date]:
    first_month = 3 * quarter - 2
    start = date(year, first_month, 1)
    next_start = date(year + 1, 1, 1) if quarter == 4 else date(year, first_month + 3, 1)
    return start, next_start - timedelta(days=1)


def fingerprint_windows(source_date: str, maturity_days: int, count: int) -> list[tuple[str, str]]:
    """The `count` latest calendar quarters that ended at least `maturity_days` before the drop, newest first.

    `source_date` is YYYYMMDD; the result is ISO (start, end) pairs. Two
    consecutive drops always share at least one window, so the comparison
    survives the quarter rolling over.
    """
    cutoff = date(int(source_date[:4]), int(source_date[4:6]), int(source_date[6:8])) - timedelta(days=maturity_days)
    year, quarter = cutoff.year, (cutoff.month - 1) // 3 + 1
    if _quarter_bounds(year, quarter)[1] > cutoff:
        year, quarter = (year - 1, 4) if quarter == 1 else (year, quarter - 1)
    windows = []
    for _ in range(count):
        start, end = _quarter_bounds(year, quarter)
        windows.append((start.isoformat(), end.isoformat()))
        year, quarter = (year - 1, 4) if quarter == 1 else (year, quarter - 1)
    return windows


def attribution_drift(previous: Fingerprint, current: Fingerprint) -> AttributionDrift:
    """Compare two fingerprints of the same window."""
    keys = set(previous) | set(current)
    moved = sum(abs(current.get(key, 0.0) - previous.get(key, 0.0)) for key in keys)
    total_before = sum(previous.values())
    total_after = sum(current.values())
    mean_total = (total_before + total_after) / 2
    return AttributionDrift(
        mass_moved=moved / mean_total if mean_total else 0.0,
        total_before=total_before,
        total_after=total_after,
        zips_before=len({zip_code for zip_code, _ in previous}),
        zips_after=len({zip_code for zip_code, _ in current}),
    )


def drift_message(
    drift: AttributionDrift,
    raw_file_name: str,
    baseline_raw_file_name: str,
    window: tuple[str, str],
    threshold: float,
) -> str:
    return (
        f"{raw_file_name}: {drift.mass_moved:.1%} of the encounter mass in {window[0]}..{window[1]} sits in "
        f"different zips than in the accepted drop {baseline_raw_file_name} (threshold {threshold:.0%}); "
        f"total {drift.total_ratio - 1:+.1%}, zips {drift.zips_before} -> {drift.zips_after}. "
        "The vendor's provider-address attribution or panel changed; see docs/README.md § Drop fingerprint. "
        f"To publish anyway, set Airflow Variable {CONST.ACCEPT_DRIFT_VARIABLE} to the drop's source_date "
        "and clear this task."
    )


def nearest_accepted_baseline(hook: PostgresHookDelphi, table: str, source_date: str) -> tuple | None:
    """The accepted drop nearest in time to the drop of `source_date` (ISO), and the latest window they share.

    Earlier wins a tie. Returns (source_date, raw_file_name, window_start,
    window_end) or None when no accepted drop shares a window. A drop that
    failed the check is not a baseline: the next drop would otherwise compare
    against the very attribution nobody accepted.
    """
    rows = hook.get_records(
        f"""
        SELECT baseline.source_date, baseline.raw_file_name, baseline.window_start, baseline.window_end
        FROM (
            SELECT DISTINCT source_date, raw_file_name, window_start, window_end
            FROM {table} WHERE accepted AND source_date <> %(day)s
        ) baseline
        JOIN (SELECT DISTINCT window_start FROM {table} WHERE source_date = %(day)s) current USING (window_start)
        ORDER BY ABS(baseline.source_date - %(day)s::date), baseline.source_date, baseline.window_start DESC
        LIMIT 1
        """,
        parameters={"day": source_date},
    )
    return rows[0] if rows else None


def _read_fingerprint(hook: PostgresHookDelphi, table: str, source_date: str, window_start: str) -> dict:
    rows = hook.get_records(
        f"SELECT zip, encountertype, encounters FROM {table} WHERE source_date = %s AND window_start = %s",
        parameters=(source_date, window_start),
    )
    return {(zip_code, encountertype): encounters for zip_code, encountertype, encounters in rows}


def _accept(hook: PostgresHookDelphi, table: str, source_date: str) -> None:
    hook.run(f"UPDATE {table} SET accepted = TRUE WHERE source_date = %s", parameters=(source_date,))


@task(pool="postgres_pool", queue="s3-to-sql")
def fingerprint_nickel_drop(filename: str, source_date: str, raw_file_name: str, chunk_start: str | None, **context):
    """Store this drop's fingerprint and fail if its attribution moved against the nearest accepted drop.

    Runs on the s3-to-sql queue: it downloads the drop and aggregates it in
    DuckDB like load_normalized_table does.
    """
    if chunk_start is not None:
        raise AirflowSkipException("History-load chunk; the drop was fingerprinted by its regular run.")
    logger = logging.getLogger("airflow.task")
    hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    table = f"{CONST.PIPELINE_ID}.{CONST.FINGERPRINT_TABLE}"
    source_day = date(int(source_date[:4]), int(source_date[4:6]), int(source_date[6:8])).isoformat()
    windows = fingerprint_windows(source_date, CONST.FINGERPRINT_MATURITY_DAYS, CONST.FINGERPRINT_WINDOWS)

    column_defs = ", ".join(f"{column} {sql_type}" for column, sql_type in CONST.FINGERPRINT_COLUMNS.items())
    hook.run(
        f"CREATE TABLE IF NOT EXISTS {table} ({column_defs}); "
        f"CREATE INDEX IF NOT EXISTS {CONST.FINGERPRINT_TABLE}_source_window ON {table} (source_date, window_start);"
    )
    # A retry replaces this drop's rows instead of duplicating them.
    hook.run(f"DELETE FROM {table} WHERE source_date = %s", parameters=(source_day,))
    select_sql = hook.render_sql(
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/{CONST.PIPELINE_ID}/fingerprint_nickel_parquet.sql"),
        params={
            "source_date": source_day,
            "raw_file_name": raw_file_name,
            "windows": windows,
            "reference_col": CONST.REFERENCE_COL,
            "encountertypes_to_keep": tuple(CONST.ENCOUNTERTYPES_MAP.keys()),
        },
        context=context,
    )
    hook.write_s3_file_to_postgres(
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=filename,
        postgres_table_name=table,
        schema_types=CONST.FINGERPRINT_COLUMNS,
        mode="append",
        select_sql=select_sql,
    )
    ((stored_rows, stored_windows),) = hook.get_records(
        f"SELECT COUNT(*), COUNT(DISTINCT window_start) FROM {table} WHERE source_date = %s", parameters=(source_day,)
    )
    if stored_rows == 0:
        # Every drop carries all of history; a drop with no rows in its mature windows is incomplete.
        raise ValueError(f"{raw_file_name} has no encounters in its mature windows {windows}; the drop is incomplete.")
    logger.info(
        "Fingerprinted %s: %d rows over %d of %d windows.", raw_file_name, stored_rows, stored_windows, len(windows)
    )

    baseline = nearest_accepted_baseline(hook, table, source_day)
    if baseline is None:
        ((accepted_drops,),) = hook.get_records(f"SELECT COUNT(DISTINCT source_date) FROM {table} WHERE accepted")
        if accepted_drops:
            logger.warning(
                "%s shares no mature window with any of the %d accepted drops (gap longer than a quarter?); "
                "accepting it unchecked as the new baseline.",
                raw_file_name,
                accepted_drops,
            )
        else:
            logger.info("First fingerprint for %s on windows %s; nothing to compare against.", raw_file_name, windows)
        _accept(hook, table, source_day)
        return
    baseline_date, baseline_raw_file_name, window_start, window_end = baseline
    window = (window_start.isoformat(), window_end.isoformat())
    drift = attribution_drift(
        _read_fingerprint(hook, table, baseline_date.isoformat(), window[0]),
        _read_fingerprint(hook, table, source_day, window[0]),
    )
    logger.info(
        "Attribution drift of %s against %s on %s..%s: mass moved %.2f%%, total %+.2f%%, zips %d -> %d",
        raw_file_name,
        baseline_raw_file_name,
        *window,
        100 * drift.mass_moved,
        100 * (drift.total_ratio - 1),
        drift.zips_before,
        drift.zips_after,
    )
    if drift.mass_moved <= CONST.MAX_ATTRIBUTION_DRIFT:
        _accept(hook, table, source_day)
        return
    if Variable.get(CONST.ACCEPT_DRIFT_VARIABLE, default=None) == source_date:
        logger.warning(
            "Attribution drift of %s accepted through Variable %s.", raw_file_name, CONST.ACCEPT_DRIFT_VARIABLE
        )
        _accept(hook, table, source_day)
        return
    raise ValueError(drift_message(drift, raw_file_name, baseline_raw_file_name, window, CONST.MAX_ATTRIBUTION_DRIFT))
