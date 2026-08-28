"""FluView (ILINet / WHO-NREVSS) S3 -> Postgres pipeline.

Consumes the three assets emitted by ``fluview_asset.py`` (ilinet / clinical /
public), reshapes each CDC sheet into long ``(signal, geo_type, geo_value,
fill_method, time_value, value)`` rows, and versions each sheet into its own
table in the ``fluview_versioned`` schema. Follows the nrevss pipeline template;
see ``dags/delphi_fluview/RESEARCH.md`` for the design rationale.

Shape notes:
- **One versioned table per sheet**, each published as its own cast-api source:
  ``fluview_ilinet`` -> ``fluview_versioned.ilinet``, ``fluview_clinical`` ->
  ``fluview_versioned.clinical``, ``fluview_public`` -> ``fluview_versioned.public``.
  Same one-DAG-many-versioned-tables pattern as claims_data. The three sheets stay
  in one DAG because they come from one CDC download and are one atomic issue --
  but they version independently (the versioning queue keys on
  ``(dag_id, version_table_name)``).
- The FluView S3 CSVs carry a preamble + CDC header with unsafe column names, so
  pulling is done by ``utils.fluview_tasks.load_sheet_to_pg`` rather than
  ``S3ToPostgresOperator`` (see that module's docstring).
- The public-labs *state* tier is seasonal (different columns), so it is pulled
  and normalized separately from the weekly (nat/hhs/cen) public tiers -- both
  land in the same ``public`` long table.
"""

import re
from datetime import datetime
from pathlib import Path

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_fluview.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
    run_sql,
)
from dags.delphi_fluview.utils.fluview_tasks import load_sheet_to_pg


@dag(
    dag_id=CONST.PIPELINE_ID,
    # Fire once all three sheet assets have been emitted for an issue.
    schedule=(CONST.ILINET_ASSET & CONST.CLINICAL_ASSET & CONST.PUBLIC_ASSET),
    start_date=datetime(2026, 2, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    params=GLOBAL_CONST.DAG_CONTROL_PARAMS,
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/fluview",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
    ],
    max_active_runs=1000,
)
def fluview():
    @task(
        inlets=[CONST.ILINET_ASSET, CONST.CLINICAL_ASSET, CONST.PUBLIC_ASSET],
        multiple_outputs=True,
    )
    def resolve_pipeline_config(**context):
        """Pull the per-sheet S3 keys + issue from the three asset events."""
        events = context["triggering_asset_events"]
        for asset in (CONST.ILINET_ASSET, CONST.CLINICAL_ASSET, CONST.PUBLIC_ASSET):
            print_asset_metadata(events, asset)

        ilinet_meta = get_asset_metadata(events, CONST.ILINET_ASSET)
        clinical_meta = get_asset_metadata(events, CONST.CLINICAL_ASSET)
        public_meta = get_asset_metadata(events, CONST.PUBLIC_ASSET)

        ilinet_keys = ilinet_meta.get("s3_keys")
        clinical_keys = clinical_meta.get("s3_keys")
        public_keys = public_meta.get("s3_keys")
        if not (ilinet_keys and clinical_keys and public_keys):
            raise AirflowFailException(
                "Expected non-empty 's3_keys' on all three fluview assets. Check upstream asset events."
            )

        # The public state tier is seasonal (different columns) -> pull separately.
        public_seasonal_keys = [k for k in public_keys if CONST.STATE_TIER_MARKER in k]
        public_weekly_keys = [k for k in public_keys if CONST.STATE_TIER_MARKER not in k]

        # Table-name prefix + report timestamp from the first key's embedded ts
        # (fluview/<date>/<sheet>_<tier>_<YYYYMMDDTHHMMSS>.csv.gz).
        ts_match = re.search(r"(\d{8}T\d{6})", ilinet_keys[0])
        if ts_match is None:
            raise AirflowFailException(f"Could not parse a timestamp from key: {ilinet_keys[0]!r}")
        file_ts = ts_match.group(1).lower()
        report_ts_nominal = pendulum.from_format(ts_match.group(1), "YYYYMMDDTHHmmss").to_datetime_string()

        versioning_config = resolve_config_bundle(GLOBAL_CONST.VERSIONING_CONFIG, events, CONST.ILINET_ASSET, context)

        return {
            "issue": ilinet_meta.get("issue"),
            "file_ts": file_ts,
            "report_ts_nominal": report_ts_nominal,
            "raw_file_name": ilinet_keys[0],
            "ilinet_keys": ilinet_keys,
            "clinical_keys": clinical_keys,
            "public_weekly_keys": public_weekly_keys,
            "public_seasonal_keys": public_seasonal_keys,
            "long_ilinet": f"ilinet_long_{file_ts}",
            "long_clinical": f"clinical_long_{file_ts}",
            "long_public": f"public_long_{file_ts}",
            "raw_ilinet": f"ilinet_raw_{file_ts}",
            "raw_clinical": f"clinical_raw_{file_ts}",
            "raw_public_weekly": f"public_weekly_raw_{file_ts}",
            "raw_public_seasonal": f"public_seasonal_raw_{file_ts}",
            "norm_ilinet": f"ilinet_norm_{file_ts}",
            "norm_clinical": f"clinical_norm_{file_ts}",
            "norm_public_weekly": f"public_weekly_norm_{file_ts}",
            "norm_public_seasonal": f"public_seasonal_norm_{file_ts}",
            "drop_temp_tables": context["params"]["drop_temp_tables"],
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    def make_create_long_table(sheet: str, table_name):
        """Create one long staging table for a sheet (one per published source)."""
        return run_sql.override(task_id=f"create_long_table_{sheet}")(
            Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "table_name": table_name,
                "columns": CONST.LONG_TABLE_COLUMNS,
                "overwrite": True,
                "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
            },
        )

    @task
    def pull_sheet(s3_keys, columns, table_name):
        if not s3_keys:
            return 0
        return load_sheet_to_pg(
            s3_keys=s3_keys,
            columns=columns,
            postgres_table_name=f"{CONST.PIPELINE_ID}.{table_name}",
            s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
            aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
            postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        )

    def normalize(task_id, from_table, to_table, value_columns, time_mode):
        return run_sql.override(task_id=task_id)(
            Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/fluview/normalize_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": from_table,
                "to_table_name": to_table,
                "value_columns": value_columns,
                "time_mode": time_mode,
            },
        )

    # One insert task per sheet, each unpivoting its signal columns into that
    # sheet's long table. (We don't dynamically-map here because the source table
    # names are XCom values, which Airflow won't let you map over with custom keys.)
    @task
    def insert_source_signals(from_table_name, long_table_name, signal_map, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        for value_column, spec in signal_map.items():
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/fluview/insert_signal.sql"),
                params={
                    "source": CONST.PIPELINE_ID,
                    "to_table_name": long_table_name,
                    "from_table_name": from_table_name,
                    "value_column": value_column,
                    "signal": spec["signal"],
                    "where_extra": spec.get("where_extra"),
                    "unique_cols": list(CONST.LONG_TABLE_PRIMARY_KEYS.keys()),
                },
                context=context,
            )

    # Reconstruct full New York ('ny') from the CDC-split 'nyc' + 'ny_minus_nyc' parts:
    # counts are summed, rates are recomputed as pooled ratios. Runs after that
    # sheet's inserts so the nyc/ny_minus_nyc rows it reads are already in the long table.
    # Every rate signal's numerator and denominator live in the same sheet, so
    # each sheet reconstructs NY from its own long table only.
    @task
    def reconstruct_ny(long_table_name, sum_signals, rate_signals, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        common = {
            "source": CONST.PIPELINE_ID,
            "to_table_name": long_table_name,
            "fill_method": CONST.NY_FILL_METHOD,
            "unique_cols": list(CONST.LONG_TABLE_PRIMARY_KEYS.keys()),
        }
        sql = Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/fluview/reconstruct_ny.sql")
        if sum_signals:
            pg_hook.run_template(
                sql=sql,
                params={**common, "mode": "sum", "sum_signals": sum_signals},
                context=context,
            )
        for signal, spec in rate_signals.items():
            pg_hook.run_template(
                sql=sql,
                params={
                    **common,
                    "mode": "rate",
                    "signal": signal,
                    "numerators": spec["numerators"],
                    "denominator": spec["denominator"],
                    "scale": spec["scale"],
                },
                context=context,
            )

    long_tables = {
        "ilinet": config["long_ilinet"],
        "clinical": config["long_clinical"],
        "public": config["long_public"],
    }
    create_long_tables = {sheet: make_create_long_table(sheet, table) for sheet, table in long_tables.items()}

    # --- ILINet -----------------------------------------------------------
    pull_ilinet = pull_sheet.override(task_id="pull_ilinet")(
        config["ilinet_keys"], CONST.ILINET_COLUMNS, config["raw_ilinet"]
    )
    norm_ilinet = normalize(
        "normalize_ilinet",
        config["raw_ilinet"],
        config["norm_ilinet"],
        list(CONST.ILINET_SIGNALS.keys()),
        "weekly",
    )
    insert_ilinet = insert_source_signals.override(task_id="insert_ilinet")(
        config["norm_ilinet"], long_tables["ilinet"], CONST.ILINET_SIGNALS
    )

    # --- Clinical labs ----------------------------------------------------
    pull_clinical = pull_sheet.override(task_id="pull_clinical")(
        config["clinical_keys"], CONST.CLINICAL_COLUMNS, config["raw_clinical"]
    )
    norm_clinical = normalize(
        "normalize_clinical",
        config["raw_clinical"],
        config["norm_clinical"],
        list(CONST.CLINICAL_SIGNALS.keys()),
        "weekly",
    )
    insert_clinical = insert_source_signals.override(task_id="insert_clinical")(
        config["norm_clinical"], long_tables["clinical"], CONST.CLINICAL_SIGNALS
    )

    # --- Public health labs (weekly: nat/hhs/cen) -------------------------
    pull_public_weekly = pull_sheet.override(task_id="pull_public_weekly")(
        config["public_weekly_keys"], CONST.PUBLIC_WEEKLY_COLUMNS, config["raw_public_weekly"]
    )
    norm_public_weekly = normalize(
        "normalize_public_weekly",
        config["raw_public_weekly"],
        config["norm_public_weekly"],
        list(CONST.PUBLIC_SIGNALS.keys()),
        "weekly",
    )
    insert_public_weekly = insert_source_signals.override(task_id="insert_public_weekly")(
        config["norm_public_weekly"], long_tables["public"], CONST.PUBLIC_SIGNALS
    )

    # --- Public health labs (seasonal: state) -----------------------------
    # Same sheet, same long table -- only the time columns differ.
    pull_public_seasonal = pull_sheet.override(task_id="pull_public_seasonal")(
        config["public_seasonal_keys"], CONST.PUBLIC_SEASONAL_COLUMNS, config["raw_public_seasonal"]
    )
    norm_public_seasonal = normalize(
        "normalize_public_seasonal",
        config["raw_public_seasonal"],
        config["norm_public_seasonal"],
        list(CONST.PUBLIC_SIGNALS.keys()),
        "seasonal",
    )
    insert_public_seasonal = insert_source_signals.override(task_id="insert_public_seasonal")(
        config["norm_public_seasonal"], long_tables["public"], CONST.PUBLIC_SIGNALS
    )

    sheet_inserts = {
        "ilinet": [insert_ilinet],
        "clinical": [insert_clinical],
        "public": [insert_public_weekly, insert_public_seasonal],
    }

    # Each sheet gets its own versioned table in the shared fluview_versioned
    # schema (fluview_versioned.{ilinet,clinical,public}), which is what the
    # cast-api sources fluview_ilinet / fluview_clinical / fluview_public point at.
    # The versioning queue keys on (dag_id, version_table_name), so the three
    # version independently of each other.
    ny_tasks = {}
    versioning_tasks = {}
    for sheet, sheet_spec in CONST.SHEETS.items():
        ny_tasks[sheet] = reconstruct_ny.override(task_id=f"reconstruct_ny_{sheet}")(
            long_tables[sheet], sheet_spec["ny_sum_signals"], sheet_spec["ny_rate_signals"]
        )
        versioning_tasks[sheet] = make_versioning_tasks.override(group_id=f"{sheet}_versioning")(
            PG_CONN_ID=GLOBAL_CONST.PG_CONN_ID,
            DAG_ID=CONST.PIPELINE_ID,
            schema=CONST.VERSIONING_SCHEMA,
            source_table_name=long_tables[sheet],
            report_ts_nominal=config["report_ts_nominal"],
            raw_file_name=config["raw_file_name"],
            version_table_name=sheet_spec["version_table_name"],
            versioning_config=config["versioning_config"],
        )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["file_ts"]
    )

    (
        config
        >> create_schemas
        >> [
            *create_long_tables.values(),
            pull_ilinet,
            pull_clinical,
            pull_public_weekly,
            pull_public_seasonal,
        ]
    )
    pull_ilinet >> norm_ilinet >> insert_ilinet
    pull_clinical >> norm_clinical >> insert_clinical
    pull_public_weekly >> norm_public_weekly >> insert_public_weekly
    pull_public_seasonal >> norm_public_seasonal >> insert_public_seasonal

    for sheet, inserts in sheet_inserts.items():
        create_long_tables[sheet] >> inserts
        inserts >> ny_tasks[sheet] >> versioning_tasks[sheet]["before"]
        versioning_tasks[sheet]["after"] >> cleanup


fluview()

if __name__ == "__main__":
    fluview().test()
