"""Lookups and deletes against nowcast_registry.model_artifacts and the prediction tables."""

import json
import logging

from dags.common.pipeline.nowcast.dag import config_key, split_geo_groups
from dags.common.pipeline.utils.nowcast_container import DOW_TO_INT

logger = logging.getLogger(__name__)

REGISTRY_TABLE = "nowcast_registry.model_artifacts"

# Mirrors the --probs default in nowcast/run_nowcast.R.
DEFAULT_PROBS = [0.05, 0.10, 0.20, 0.50, 0.80, 0.90, 0.95]

# delphiNowcasters' .serialize_params keeps these as JSON arrays at any length.
_ARRAY_PARAMS = frozenset({"exogenous_signals"})


def _simplify_vectors(params: dict) -> dict:
    """Mirror jsonlite::fromJSON(simplifyVector=TRUE): length-1 scalar arrays become scalars, also in nested dicts."""
    return {
        key: _simplify_vectors(value)
        if isinstance(value, dict)
        else value[0]
        if key not in _ARRAY_PARAMS
        and isinstance(value, list)
        and len(value) == 1
        and isinstance(value[0], (str, int, float, bool))
        else value
        for key, value in params.items()
    }


def _null_to_empty_object(value):
    """Mirror jsonlite::toJSON on simplifyVector=FALSE input: a NULL list member serializes as {}."""
    if value is None:
        return {}
    if isinstance(value, dict):
        return {key: _null_to_empty_object(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_null_to_empty_object(item) for item in value]
    return value


def registry_params(nowcast_config: dict, preferred_dow: str, training_exclusions: list[dict] | None) -> dict:
    """Return the ``params`` JSON that run_nowcast.R stores in the registry for *nowcast_config*.

    run_nowcast.R merges the model params over ``probs`` and ``preferred_dow``, then
    adds ``exclusions`` (see ``.artifact_params`` in delphiNowcasters). The result
    must equal the registry row under jsonb equality, so the JSON round trip of
    jsonlite is reproduced here.
    """
    return {
        "probs": DEFAULT_PROBS,
        "preferred_dow": DOW_TO_INT[preferred_dow],
        **_simplify_vectors(nowcast_config["params"]),
        "exclusions": _null_to_empty_object(training_exclusions or []),
    }


def resolve_artifact_id(
    hook, nowcast_config: dict, preferred_dow: str, source: str, training_exclusions: list[dict] | None
) -> str | None:
    """Return the registry artifact ID of *nowcast_config*, or None if it has no registry row.

    Matches on jsonb equality with ``registry_params``, so *training_exclusions*
    must be the exclusions that the runs passed to run_nowcast.R.
    Raises ValueError if more than one artifact ID matches: jsonb equality ignores
    key order, but the artifact ID hash of run_nowcast.R did not always ignore it.
    """
    rows = hook.get_records(
        f"SELECT DISTINCT artifact_id FROM {REGISTRY_TABLE}"
        " WHERE nowcaster = %s AND signal = %s AND source = %s AND params = %s::jsonb",
        parameters=(
            nowcast_config["model"],
            nowcast_config["signal"],
            source,
            json.dumps(registry_params(nowcast_config, preferred_dow, training_exclusions)),
        ),
    )
    if len(rows) > 1:
        raise ValueError(
            f"{nowcast_config['model']}/{nowcast_config['signal']} (source {source!r}) matches more than one"
            f" artifact ID: {sorted(row[0] for row in rows)}"
        )
    return rows[0][0] if rows else None


def annotate_artifact_ids(
    hook, nowcast_configs: list[dict], preferred_dow: str, source: str, training_exclusions: list[dict] | None
) -> list[dict]:
    """Return each config in *nowcast_configs* with its registry ``artifact_id`` attached."""
    return [
        {
            **nowcast_config,
            "artifact_id": resolve_artifact_id(hook, nowcast_config, preferred_dow, source, training_exclusions),
        }
        for nowcast_config in nowcast_configs
    ]


def _registry_exists(hook) -> bool:
    return hook.get_first("SELECT to_regclass(%s)", parameters=(REGISTRY_TABLE,))[0] is not None


def missing_report_dates(
    hook,
    report_dates: list[str],
    nowcast_configs_by_source: dict[str, list[dict]],
    preferred_dow: str,
    training_exclusions: list[dict] | None,
) -> dict[str, dict[str, list[str]]]:
    """Return, for each source, the dates in *report_dates* with the geo groups of configs that did not finish them.

    *nowcast_configs_by_source* maps each registry source label to its configs.
    The result maps each source to ``{report_date: [config_key, ...]}`` and has only
    dates with at least one unfinished geo group. A date is finished when the registry
    has a row for the config, source, and geo group with ``train_data_end`` on that date
    and a ``finished_at``. run_nowcast.R sets ``finished_at`` also when a date produces
    zero predictions (too little training history, or reference values not yet final),
    so those are not re-run. A run that died during the fit has no ``finished_at`` and
    is re-run, also if it is still in progress.
    """
    if not _registry_exists(hook):
        logger.info("%s does not exist; all %d report dates are missing", REGISTRY_TABLE, len(report_dates))
        return {
            source: {
                report_date: [config_key(nowcast_config) for nowcast_config in split_geo_groups(nowcast_configs)]
                for report_date in report_dates
            }
            for source, nowcast_configs in nowcast_configs_by_source.items()
        }

    missing_by_source: dict[str, dict[str, list[str]]] = {}
    for source, nowcast_configs in nowcast_configs_by_source.items():
        missing: dict[str, list[str]] = {report_date: [] for report_date in report_dates}
        for nowcast_config in split_geo_groups(nowcast_configs):
            rows = hook.get_records(
                f"SELECT DISTINCT train_data_end::text FROM {REGISTRY_TABLE}"
                " WHERE nowcaster = %s AND signal = %s AND source = %s AND params = %s::jsonb"
                " AND geo_types = %s::text[] AND finished_at IS NOT NULL",
                parameters=(
                    nowcast_config["model"],
                    nowcast_config["signal"],
                    source,
                    json.dumps(registry_params(nowcast_config, preferred_dow, training_exclusions)),
                    sorted(set(nowcast_config["geo_type"])),
                ),
            )
            finished = {row[0] for row in rows}
            key = config_key(nowcast_config)
            config_missing = [report_date for report_date in report_dates if report_date[:10] not in finished]
            logger.info(
                "%s/%s: %d of %d report dates already finished",
                source,
                key,
                len(report_dates) - len(config_missing),
                len(report_dates),
            )
            for report_date in config_missing:
                missing[report_date].append(key)
        missing_by_source[source] = {report_date: keys for report_date, keys in missing.items() if keys}
    return missing_by_source


def _prediction_table(hook, table_name: str) -> str | None:
    """Return the schema-qualified ``*_nowcasts`` table called *table_name*, or None if no table has that name."""
    rows = hook.get_records(
        "SELECT table_schema FROM information_schema.tables WHERE table_name = %s AND table_schema LIKE %s",
        parameters=(table_name, r"%\_nowcasts"),
    )
    if len(rows) > 1:
        raise ValueError(f"{table_name} is in more than one nowcasts schema: {sorted(row[0] for row in rows)}")
    return f"{rows[0][0]}.{table_name}" if rows else None


def drop_nowcasts(
    hook,
    source: str,
    artifact_id: str,
    start_date: str,
    end_date: str,
    dry_run: bool,
) -> dict[str, int]:
    """Delete the predictions and registry rows of *artifact_id* for report dates in [start_date, end_date].

    Registry rows are deleted too, so that ``missing_report_dates`` reports the
    dates as missing again. A registry row stays when predictions outside the
    range still reference its ``run_id`` (before migration 0018, report dates with
    identical training data shared one row). With *dry_run*, only count the rows.

    Returns the number of ``predictions`` and ``registry`` rows that match.
    """
    row = hook.get_first(
        f"SELECT nowcaster FROM {REGISTRY_TABLE} WHERE artifact_id = %s AND source = %s LIMIT 1",
        parameters=(artifact_id, source),
    )
    if row is None:
        raise ValueError(f"No registry rows for artifact_id={artifact_id!r} source={source!r}")
    prediction_table = _prediction_table(hook, f"{row[0]}_{artifact_id}")
    has_predictions = prediction_table is not None
    params = {"artifact_id": artifact_id, "source": source, "start_date": start_date, "end_date": end_date}

    predictions_where = "report_time BETWEEN %(start_date)s AND %(end_date)s"
    registry_where = (
        "artifact_id = %(artifact_id)s AND source = %(source)s"
        " AND train_data_end BETWEEN %(start_date)s AND %(end_date)s"
    )
    if has_predictions:
        registry_where += f" AND NOT EXISTS (SELECT 1 FROM {prediction_table} AS predictions"
        registry_where += f" WHERE predictions.run_id = registry.run_id AND NOT ({predictions_where}))"

    counts = {
        "predictions": hook.get_first(
            f"SELECT count(*) FROM {prediction_table} WHERE {predictions_where}", parameters=params
        )[0]
        if has_predictions
        else 0,
        "registry": hook.get_first(
            f"SELECT count(*) FROM {REGISTRY_TABLE} AS registry WHERE {registry_where}", parameters=params
        )[0],
    }
    logger.info(
        "%s rows for %s in [%s, %s]: %s",
        "Would drop" if dry_run else "Dropping",
        artifact_id,
        start_date,
        end_date,
        counts,
    )
    if dry_run:
        return counts

    statements = [f"DELETE FROM {REGISTRY_TABLE} AS registry WHERE {registry_where}"]
    if has_predictions:
        statements.insert(0, f"DELETE FROM {prediction_table} WHERE {predictions_where}")
    hook.run(statements, parameters=params)
    return counts
