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


def value_filter(column: str, values: set[str]) -> str:
    """Return an ``AND v.{column} IN (...)`` clause for *values*.

    The null nowcast is only a baseline for the models, so an empty set
    gives a clause that matches no rows.
    """
    if not values:
        return "AND FALSE"
    quoted = ", ".join(f"'{value}'" for value in sorted(values))
    return f"AND v.{column} IN ({quoted})"


def score_nowcast_evaluation(
    hook,
    *,
    nowcasts_schema: str,
    versioned_schema: str,
    versioned_table: str,
    dow: int,
    start_date: str,
    end_date: str,
    lookback_days: int,
    artifacts: list[tuple[str, str]],
    truth_query: str,
    fill_method_filter: str = "",
    score_models: bool = True,
    score_null: bool = True,
) -> None:
    """Score model predictions and the null nowcast, then compute rel_wis.

    Both kinds of score table keep the rows outside [start_date, end_date],
    so a skipped kind keeps the scores of earlier runs.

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
        DOW integer anchor (Sun=0..Sat=6) used to snap reference dates.
    start_date, end_date:
        Inclusive date range for scoring (ISO format strings).
    lookback_days:
        How far back from each origin date the null model lookback window extends.
    artifacts:
        ``(nowcaster, artifact_id)`` pairs to score.
    truth_query:
        A fully-rendered SQL SELECT that returns ``(signal, reference_time,
        geo_type, geo_value, true_value)`` — built from ``truth_query.sql``.
        Only the geo types that the models predict are kept.
    fill_method_filter:
        An ``AND fill_method IN (...)`` clause for the null nowcast's versioned
        reads, or an empty string; see ``evaluation_dag.fill_method_filter``.
    score_models, score_null:
        If False, do not write the model score tables or the null score
        tables, respectively.
    """
    date_params = {"start_date": start_date, "end_date": end_date}
    truth_tmp = f"{nowcasts_schema}.truth_tmp"

    prediction_tables: list[str] = []
    per_model_bounds: list[tuple[int | None, int | None]] = []
    model_geo_types: set[str] = set()
    model_signals: set[str] = set()
    for nowcaster, artifact_id in artifacts:
        table = f"{nowcaster}_{artifact_id}"
        if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{table}",))[0] is None:
            log.info("Prediction table %s.%s not found, skipping", nowcasts_schema, table)
            continue
        prediction_tables.append(table)
        row = hook.get_first(
            "SELECT MIN(horizon), MAX(horizon), array_agg(DISTINCT geo_type), array_agg(DISTINCT signal)"
            f" FROM {nowcasts_schema}.{table}"
            f" WHERE report_time BETWEEN %(start_date)s AND %(end_date)s",
            parameters=date_params,
        )
        if row and row[0] is not None:
            per_model_bounds.append((row[0], row[1]))
            model_geo_types.update(row[2])
            model_signals.update(row[3])
    log.info("Model geo types: %s, signals: %s", sorted(model_geo_types), sorted(model_signals))

    # Postgres pushes the geo_type filter down into the truth query's scan.
    hook.run(
        [
            f"DROP TABLE IF EXISTS {truth_tmp}",
            f"CREATE TABLE {truth_tmp} AS SELECT * FROM ({truth_query}\n) truth WHERE geo_type = ANY(%(geo_types)s)",
        ],
        parameters={"geo_types": sorted(model_geo_types)},
    )

    if score_models:
        for table in prediction_tables:
            score_table = f"{table}_scores"
            sql = (
                (_SQL_DIR / "score_table_ddl.sql")
                .read_text()
                .format(
                    schema=nowcasts_schema,
                    score_table=score_table,
                )
            )
            log.info("Creating score table %s.%s", nowcasts_schema, score_table)
            hook.run(sql)
            sql = (
                (_SQL_DIR / "compute_scores.sql")
                .read_text()
                .format(
                    schema=nowcasts_schema,
                    table=table,
                    score_table=score_table,
                    truth_table=truth_tmp,
                )
            )
            hook.run(sql, parameters=date_params)
    else:
        log.info("Skipping model scoring")

    if not score_null:
        log.info("Skipping null nowcast scoring")
        return

    hook.run((_SQL_DIR / "null_score_ddl.sql").read_text().format(schema=nowcasts_schema))

    min_horizon, max_horizon = compute_horizon_bounds(per_model_bounds)
    log.info("Null nowcast horizon range: [%d, %d]", min_horizon, max_horizon)

    setup_sql = Template((_SQL_DIR / "null_nowcast_setup.sql").read_text()).render(
        schema=nowcasts_schema,
        versioned_schema=versioned_schema,
        versioned_table=versioned_table,
        dow=dow,
        start_date=start_date,
        end_date=end_date,
        lookback_days=lookback_days,
        fill_method_filter=fill_method_filter,
        geo_type_filter=value_filter("geo_type", model_geo_types),
        signal_filter=value_filter("signal", model_signals),
    )
    hook.run([s.strip() for s in setup_sql.split(";") if s.strip()])

    for null_table, missing_fill in [("null_scores", "0"), ("null_fill_forward_scores", "mr.value")]:
        sql = Template((_SQL_DIR / "score_null_nowcast.sql").read_text()).render(
            schema=nowcasts_schema,
            null_table=null_table,
            truth_table=truth_tmp,
            dow=dow,
            start_date=start_date,
            end_date=end_date,
            min_horizon=min_horizon,
            max_horizon=max_horizon,
            missing_fill=missing_fill,
        )
        hook.run(sql)
