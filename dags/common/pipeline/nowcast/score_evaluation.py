"""Scoring logic for nowcast evaluation.

``score_nowcast_evaluation`` runs the full SQL scoring pipeline for one
evaluation run and can be called as a standalone function (e.g. from a
rescoring script) or from inside the Airflow score task.
"""

import logging
from pathlib import Path

from jinja2 import Template

_SQL_DIR = Path("include/sql/nowcasting")
log = logging.getLogger(__name__)


def compute_horizon_bounds(
    per_model_bounds: list[tuple[int | None, int | None]],
    default_min: int = -12,
    default_max: int = 0,
) -> tuple[int, int]:
    """Compute global horizon range from per-model (min, max) pairs.

    Filters out None entries (models with no rows in the date window).
    The returned max is always at least default_max (0) so the null model
    always scores at least horizon=0.
    """
    vals = [v for lo, hi in per_model_bounds for v in (lo, hi) if v is not None]
    if not vals:
        return default_min, default_max
    return min(vals), max(max(vals), default_max)


def score_nowcast_evaluation(
    hook,
    *,
    nowcasts_schema: str,
    versioned_schema: str,
    versioned_table: str,
    dow: int,
    snap_to_dow: bool = True,
    score_fill_forward: bool = True,
    start_date: str,
    end_date: str,
    lookback_days: int,
    geo_types: list[str] | None = None,
    artifacts: list[tuple[str, str]],
    truth_query: str,
) -> None:
    """Score model predictions and the null nowcast, then compute rel_wis.

    Parameters
    ----------
    hook:
        A PostgresHookDelphi (or compatible) instance.
    nowcasts_schema:
        Schema holding prediction and score tables (e.g. ``nhsn_nowcasts``).
    versioned_schema:
        Schema holding the versioned source data (e.g. ``nhsn_versioned``).
    versioned_table:
        Table name within *versioned_schema* (e.g. ``main``).
    dow:
        DOW integer anchor (Sun=0..Sat=6) used to snap target dates.
    start_date, end_date:
        Inclusive date range for scoring (ISO format strings).
    lookback_days:
        How far back from each origin date the null model lookback window extends.
    artifacts:
        ``(nowcaster, artifact_id)`` pairs to score.
    truth_query:
        A fully-rendered SQL SELECT that returns ``(target, target_end_date,
        geo_type, geo_value, true_value)`` — built from ``truth_query.sql``.
    """
    date_params = {"start_date": start_date, "end_date": end_date}
    truth_tmp = f"{nowcasts_schema}.truth_tmp"
    origin_dates_tmp = f"{nowcasts_schema}.prediction_origin_dates_tmp"

    # Single scan: existence check + horizon bounds + target_end_date range.
    valid_artifacts: list[tuple[str, str]] = []
    per_model_bounds: list[tuple[int, int]] = []
    ted_bounds: list[tuple[str, str]] = []

    for nowcaster, artifact_id in artifacts:
        table = f"{nowcaster}_{artifact_id}"
        if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{table}",))[0] is None:
            log.info("Prediction table %s.%s not found, skipping", nowcasts_schema, table)
            continue
        valid_artifacts.append((nowcaster, artifact_id))
        row = hook.get_first(
            f"SELECT MIN(horizon), MAX(horizon),"
            f"       MIN(target_end_date)::text, MAX(target_end_date)::text"
            f" FROM {nowcasts_schema}.{table}"
            f" WHERE origin_date BETWEEN %(start_date)s AND %(end_date)s",
            parameters=date_params,
        )
        if row and row[0] is not None:
            per_model_bounds.append((row[0], row[1]))
            ted_bounds.append((row[2], row[3]))

    if not valid_artifacts:
        log.warning("No valid prediction tables found; nothing to score")
        return

    geo_types_tmp = f"{nowcasts_schema}.prediction_geo_types_tmp"

    # Materialise prediction origin_dates (restrict null scoring to dates with predictions).
    origin_dates_union = " UNION ".join(
        f"SELECT DISTINCT origin_date"
        f" FROM {nowcasts_schema}.{nowcaster}_{artifact_id}"
        f" WHERE origin_date BETWEEN '{start_date}'::date AND '{end_date}'::date"
        for nowcaster, artifact_id in valid_artifacts
    )
    # Use the explicit geo_types list when provided; otherwise derive from prediction tables.
    if geo_types is not None:
        geo_types_values = ", ".join(f"('{gt}')" for gt in geo_types)
        geo_types_select = f"SELECT geo_type FROM (VALUES {geo_types_values}) AS _gt(geo_type)"
    else:
        geo_types_select = " UNION ".join(
            f"SELECT DISTINCT geo_type"
            f" FROM {nowcasts_schema}.{nowcaster}_{artifact_id}"
            f" WHERE origin_date BETWEEN '{start_date}'::date AND '{end_date}'::date"
            for nowcaster, artifact_id in valid_artifacts
        )
    hook.run(
        [
            f"DROP TABLE IF EXISTS {origin_dates_tmp}",
            f"CREATE TABLE {origin_dates_tmp} AS {origin_dates_union}",
            f"DROP TABLE IF EXISTS {geo_types_tmp}",
            f"CREATE TABLE {geo_types_tmp} AS {geo_types_select}",
        ]
    )

    # Build truth_tmp restricted to the target_end_date range present in predictions.
    if ted_bounds:
        min_ted = min(r[0] for r in ted_bounds)
        max_ted = max(r[1] for r in ted_bounds)
        restricted_truth = (
            f"SELECT * FROM ({truth_query}) _tq"
            f" WHERE _tq.target_end_date BETWEEN '{min_ted}'::date AND '{max_ted}'::date"
        )
    else:
        restricted_truth = truth_query
    hook.run(
        [
            f"DROP TABLE IF EXISTS {truth_tmp}",
            f"CREATE TABLE {truth_tmp} AS {restricted_truth}",
        ]
    )

    # Score each model prediction table.
    for nowcaster, artifact_id in valid_artifacts:
        table = f"{nowcaster}_{artifact_id}"
        score_table = f"{table}_scores"
        hook.run((_SQL_DIR / "score_table_ddl.sql").read_text().format(schema=nowcasts_schema, score_table=score_table))
        log.info("Scoring %s.%s", nowcasts_schema, table)
        hook.run(
            (_SQL_DIR / "compute_scores.sql")
            .read_text()
            .format(
                schema=nowcasts_schema,
                table=table,
                score_table=score_table,
                truth_table=truth_tmp,
            ),
            parameters=date_params,
        )

    # Null model scoring.
    hook.run((_SQL_DIR / "null_score_ddl.sql").read_text().format(schema=nowcasts_schema))

    min_horizon, max_horizon = compute_horizon_bounds(per_model_bounds)
    log.info("Null nowcast horizon range: [%d, %d]", min_horizon, max_horizon)

    # Derive the eval targets from the model score tables so the null skip
    # condition only considers dates scored for *these* signals. Without this
    # filter, null_scores rows for other signal groups (e.g. NHSN) would mark
    # the outpatient origin_dates as already-done and skip them.
    eval_targets: list[str] = []
    if valid_artifacts:
        nowcaster0, artifact_id0 = valid_artifacts[0]
        rows = hook.get_records(
            f"SELECT DISTINCT target FROM {nowcasts_schema}.{nowcaster0}_{artifact_id0}_scores"
            f" WHERE origin_date BETWEEN %(start_date)s AND %(end_date)s",
            parameters=date_params,
        )
        eval_targets = [row[0] for row in rows]

    # Per-date incremental skip: remove origin_dates already scored in all null tables.
    # Filter by eval_targets so rows from unrelated signals don't ghost-skip this eval.
    # Use INTERSECT rather than JOIN to avoid cross-product explosion on the wide PK.
    target_clause = (
        " AND target = ANY(ARRAY[{}]::text[])".format(", ".join(f"'{t}'" for t in eval_targets)) if eval_targets else ""
    )
    if score_fill_forward:
        skip_condition = (
            f"SELECT DISTINCT origin_date FROM {nowcasts_schema}.null_scores"
            f" WHERE origin_date IN (SELECT origin_date FROM {origin_dates_tmp}){target_clause}"
            f" INTERSECT"
            f" SELECT DISTINCT origin_date FROM {nowcasts_schema}.null_fill_forward_scores"
            f" WHERE origin_date IN (SELECT origin_date FROM {origin_dates_tmp}){target_clause}"
        )
    else:
        skip_condition = (
            f"SELECT DISTINCT origin_date FROM {nowcasts_schema}.null_scores"
            f" WHERE origin_date IN (SELECT origin_date FROM {origin_dates_tmp}){target_clause}"
        )
    hook.run(f"DELETE FROM {origin_dates_tmp} WHERE origin_date IN ({skip_condition})")

    remaining_count = hook.get_first(f"SELECT COUNT(*) FROM {origin_dates_tmp}")[0]
    if remaining_count == 0:
        log.info("Null scores already present for all prediction origin_dates; skipping")
        return

    log.info("Running null nowcast setup for %d origin_dates", remaining_count)
    setup_sql = Template((_SQL_DIR / "null_nowcast_setup.sql").read_text()).render(
        schema=nowcasts_schema,
        versioned_schema=versioned_schema,
        versioned_table=versioned_table,
        dow=dow,
        snap_to_dow=snap_to_dow,
        lookback_days=lookback_days,
    )
    hook.run([s.strip() for s in setup_sql.split(";") if s.strip()])

    null_tables = [("null_scores", "0")]
    if score_fill_forward:
        null_tables.append(("null_fill_forward_scores", "mr.value"))
    for null_table, missing_fill in null_tables:
        sql = Template((_SQL_DIR / "score_null_nowcast.sql").read_text()).render(
            schema=nowcasts_schema,
            null_table=null_table,
            truth_table=truth_tmp,
            dow=dow,
            snap_to_dow=snap_to_dow,
            min_horizon=min_horizon,
            max_horizon=max_horizon,
            missing_fill=missing_fill,
        )
        hook.run(sql)
