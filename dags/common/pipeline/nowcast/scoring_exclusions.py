"""Keys that the nowcast evaluation leaves out of all comparisons.

The evaluation leaves out a score or prediction row if:

- Its report time or reference time is in a training exclusion window of the
  pipeline (for example, the 2025 government shutdown). The rule matches the
  rows that ``run_nowcast.R`` removes from the training data: all geos, or the
  ``geo_values`` of ``geo_type`` if a rule gives both.
- Its key ``(signal, report_time, geo_type, geo_value)`` is stale: the as-of
  data has no value for a reference time less than *max_latency_weeks* before
  the report week. The null scoring writes the latest reference time with a
  value to ``{nowcasts_schema}.data_latency`` (see ``null_nowcast_setup.sql``).
  No model or null nowcast has information for a stale key.
"""

import polars as pl

_DOW_SNAP = "mod(EXTRACT(DOW FROM {column})::int - {dow} + 7, 7)"

STALE_KEY_SCHEMA: dict = {
    "signal": pl.String,
    "geo_type": pl.String,
    "geo_value": pl.String,
    "first_report_time": pl.Date,
    "last_report_time": pl.Date,
    "n_report_times": pl.Int64,
    "latest_reference_time": pl.Date,
}


def _stale_condition(latency_alias: str, report_time: str, dow: int, max_latency_weeks: int) -> str:
    report_week = f"{report_time} - {_DOW_SNAP.format(column=report_time, dow=dow)}"
    return (
        f"({latency_alias}.latest_reference_time IS NULL"
        f" OR {latency_alias}.latest_reference_time < {report_week} - {7 * max_latency_weeks})"
    )


def _exclusion_condition(alias: str, rule: dict) -> str:
    start, end = rule["start"], rule["end"]
    # A reference time is the anchor day of a week of time values, so the week
    # is in the window if any of its 7 days is.
    in_window = (
        f"({alias}.report_time BETWEEN '{start}'::date AND '{end}'::date"
        f" OR {alias}.reference_time BETWEEN '{start}'::date - 6 AND '{end}'::date)"
    )
    if rule.get("geo_type") and rule.get("geo_values"):
        geo_values = ", ".join(f"'{geo_value}'" for geo_value in rule["geo_values"])
        return f"({in_window} AND {alias}.geo_type = '{rule['geo_type']}' AND {alias}.geo_value IN ({geo_values}))"
    return in_window


def compared_rows_clause(
    alias: str,
    nowcasts_schema: str,
    dow: int,
    max_latency_weeks: int | None,
    exclusions: list[dict] | None,
) -> str:
    """Return ``AND ...`` conditions that keep the rows of *alias* that the evaluation compares.

    *alias* is a table with ``signal``, ``report_time``, ``reference_time``,
    ``geo_type`` and ``geo_value`` columns. With no latency limit and no
    exclusions, the clause is empty.
    """
    conditions = [f"NOT {_exclusion_condition(alias, rule)}" for rule in exclusions or []]
    if max_latency_weeks is not None:
        stale = _stale_condition("latency", f"{alias}.report_time", dow, max_latency_weeks)
        conditions.append(
            f"NOT EXISTS (SELECT 1 FROM {nowcasts_schema}.data_latency AS latency"
            f" WHERE latency.dow = {dow} AND latency.signal = {alias}.signal"
            f" AND latency.report_time = {alias}.report_time"
            f" AND latency.geo_type = {alias}.geo_type AND latency.geo_value = {alias}.geo_value"
            f" AND {stale})"
        )
    return "".join(f"\n  AND {condition}" for condition in conditions)


def check_data_latency(hook, nowcasts_schema: str, dow: int, start_date: str, end_date: str) -> None:
    """Raise if the null scoring has not written ``data_latency`` for the window."""
    table = f"{nowcasts_schema}.data_latency"
    exists = hook.get_first("SELECT to_regclass(%s)", parameters=(table,))[0] is not None
    if (
        exists
        and hook.get_first(
            f"SELECT EXISTS (SELECT 1 FROM {table} WHERE dow = %s AND report_time BETWEEN %s AND %s)",
            parameters=(dow, start_date, end_date),
        )[0]
    ):
        return
    raise ValueError(
        f"{table} has no rows for dow {dow} from {start_date} to {end_date};"
        " score the null nowcast first (set force_null_score)"
    )


def stale_keys_sql(nowcasts_schema: str, dow: int, max_latency_weeks: int) -> str:
    """Return a SELECT of the stale keys per geo, for the parameters (start_date, end_date, signals)."""
    stale = _stale_condition("latency", "latency.report_time", dow, max_latency_weeks)
    return f"""
        SELECT signal, geo_type, geo_value,
               MIN(report_time) AS first_report_time,
               MAX(report_time) AS last_report_time,
               COUNT(*) AS n_report_times,
               MAX(latest_reference_time) AS latest_reference_time
        FROM {nowcasts_schema}.data_latency AS latency
        WHERE dow = {dow}
          AND report_time BETWEEN %s AND %s
          AND signal = ANY(%s)
          AND {stale}
        GROUP BY signal, geo_type, geo_value
        ORDER BY signal, geo_type, geo_value
    """
