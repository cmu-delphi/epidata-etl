"""The nowcast artifacts that the API serves by default, from the ``recommended`` key of the nowcast configs."""

import json
import logging

from dags.common.pipeline.nowcast.registry import REGISTRY_TABLE, registry_params

logger = logging.getLogger(__name__)

RECOMMENDED_TABLE = "nowcast_registry.recommended_artifacts"


def recommended_rows(nowcast_configs: list[dict]) -> list[dict]:
    """Return one row per recommended config and geo type, with the config that makes it.

    A config is recommended when it has a ``recommended`` dict:
    ``{"default": bool, "geo_types": list[str]}``. ``default`` (False if absent) marks the
    artifact that the API serves when the request does not name an artifact.
    ``geo_types`` (absent for all geo types) limits the row to these geo types.
    A row with ``geo_type`` None applies to the geo types that no other row of the
    signal and nowcaster names.
    """
    return [
        {
            "signal": nowcast_config["signal"],
            "nowcaster": nowcast_config["model"],
            "geo_type": geo_type,
            "is_default": nowcast_config["recommended"].get("default", False),
            "nowcast_config": nowcast_config,
        }
        for nowcast_config in nowcast_configs
        if "recommended" in nowcast_config
        for geo_type in nowcast_config["recommended"].get("geo_types", [None])
    ]


def validate_recommendations(nowcast_configs: list[dict]) -> None:
    """Raise ValueError if the ``recommended`` keys of *nowcast_configs* conflict.

    One config at most is recommended per signal, nowcaster, and geo type; one config
    at most is the default per signal and geo type; and a config can be recommended
    only for geo types that it runs.
    """
    errors = []
    for nowcast_config in nowcast_configs:
        recommended = nowcast_config.get("recommended")
        if recommended is None:
            continue
        unknown_keys = set(recommended) - {"default", "geo_types"}
        if unknown_keys:
            errors.append(f"{nowcast_config['model']}/{nowcast_config['signal']}: unknown keys {sorted(unknown_keys)}")
        run_geo_types = {geo_type for geo_group in nowcast_config["geo_groups"] for geo_type in geo_group}
        not_run = set(recommended.get("geo_types", [])) - run_geo_types
        if not_run:
            errors.append(
                f"{nowcast_config['model']}/{nowcast_config['signal']}: recommended for geo types it does not run:"
                f" {sorted(not_run)}"
            )

    rows = recommended_rows(nowcast_configs)
    for checked_rows, key_columns, description in [
        (rows, ("signal", "nowcaster", "geo_type"), "recommended configs"),
        ([row for row in rows if row["is_default"]], ("signal", "geo_type"), "default configs"),
    ]:
        seen = set()
        for row in checked_rows:
            key = tuple(row[column] for column in key_columns)
            if key in seen:
                errors.append(f"more than one of the {description} for {dict(zip(key_columns, key))}")
            seen.add(key)

    if errors:
        raise ValueError("Conflicting nowcast recommendations:\n" + "\n".join(errors))


def sync_recommendations(
    hook,
    source: str,
    nowcast_configs: list[dict],
    preferred_dow: str,
    training_exclusions: list[dict] | None,
) -> None:
    """Replace the rows of *source* in the recommendations table with the recommended configs.

    The artifact ID of each config comes from its registry rows, so a config must have
    run (registered) at least once. If a recommended config has no registry row, the
    table is not changed and ValueError is raised, so that the API keeps the previous
    recommendations instead of a partial set.
    """
    rows = recommended_rows(nowcast_configs)
    unregistered = []
    for row in rows:
        found = hook.get_first(
            f"SELECT artifact_id FROM {REGISTRY_TABLE}"
            " WHERE nowcaster = %s AND signal = %s AND source = %s AND params = %s::jsonb"
            " ORDER BY created_at DESC LIMIT 1",
            parameters=(
                row["nowcaster"],
                row["signal"],
                source,
                json.dumps(registry_params(row["nowcast_config"], preferred_dow, training_exclusions)),
            ),
        )
        if found is None:
            unregistered.append(f"{row['nowcaster']}/{row['signal']}/{row['geo_type'] or 'all geo types'}")
        else:
            row["artifact_id"] = found[0]
    if unregistered:
        raise ValueError(
            f"Recommended configs of source {source} have no registry rows; recommendations not changed: {unregistered}"
        )

    table_rows = [
        {column: row[column] for column in ("signal", "nowcaster", "geo_type", "artifact_id", "is_default")}
        for row in rows
    ]
    # One transaction, so that the API never sees the table without the rows of this source.
    # The lock serializes concurrent runs of the source; without it, an INSERT can conflict with rows of another run.
    hook.run(
        [
            "SELECT pg_advisory_xact_lock(hashtext('recommended_artifacts:' || %(source)s))",
            f"DELETE FROM {RECOMMENDED_TABLE} WHERE source = %(source)s",
            f"INSERT INTO {RECOMMENDED_TABLE} (source, signal, nowcaster, geo_type, artifact_id, is_default)"
            " SELECT %(source)s, signal, nowcaster, geo_type, artifact_id, is_default"
            " FROM jsonb_to_recordset(%(rows)s::jsonb)"
            " AS recommended(signal TEXT, nowcaster TEXT, geo_type TEXT, artifact_id TEXT, is_default BOOLEAN)",
        ],
        parameters={"source": source, "rows": json.dumps(table_rows)},
    )
    logger.info("Recommendations of source %s: %s", source, table_rows)
