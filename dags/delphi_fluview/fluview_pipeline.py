"""FluView (ILINet / respiratory lab) S3 -> Postgres pipeline.

Consumes the three assets emitted by ``fluview_asset.py`` (ilinet /
resp_lab_clinical / resp_lab_ph), reshapes each CDC sheet into long
``(signal, geo_type, geo_value,
fill_method, time_value, value)`` rows, and versions each sheet into its own
table in the ``fluview_versioned`` schema. ``README.md`` explains the flow and
``INDICATOR_ANALYSIS_SUMMARY.md`` records the design decisions.

Shape notes:
- **One versioned table per sheet**, each published as its own cast-api source:
  ``fluview_ilinet`` -> ``fluview_versioned.ilinet``,
  ``fluview_resp_lab_clinical`` -> ``fluview_versioned.resp_lab_clinical``,
  ``fluview_resp_lab_ph`` -> ``fluview_versioned.resp_lab_ph``. (CDC calls the two
  lab sheets WHO/NREVSS; ``resp_lab`` is the term CDC asked us to publish under.)
  Same one-DAG-many-versioned-tables pattern as claims_data. The three sheets stay
  in one DAG because they come from one CDC download and are one atomic issue --
  but they version independently (the versioning queue keys on
  ``(dag_id, version_table_name)``).
- **pull, normalize, reconstruct_ny and melt are each one task** that loops over
  the ``SHEETS`` registry, rather than one task per sheet; only versioning stays
  a task group per sheet, since its shared queue sensor is keyed on the version
  table and the three tables must keep versioning independently.
- The FluView S3 CSVs carry a preamble + CDC header with unsafe column names, so
  pulling is done by ``utils.fluview_tasks.load_sheets_to_pg`` rather than
  ``S3ToPostgresOperator`` (see that module's docstring).
- The public-health-lab *state* geo tier is seasonal (different columns) while the
  nat/hhs/cen geo tiers are weekly; both land in one ``resp_lab_ph`` raw table
  (``normalize_table.sql`` picks the time shape per row) and one long table.
- Lab sheets (resp_lab_clinical / resp_lab_ph) only exist from issue 201839
  onward; older issues emit those two assets with an empty ``s3_keys``, and
  the pipeline runs their branches to completion with zero rows.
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
)
from dags.delphi_fluview.utils.fluview_tasks import load_sheets_to_pg


@dag(
    dag_id=CONST.PIPELINE_ID,
    # Fire once all three sheet assets have been emitted for an issue.
    schedule=(CONST.ILINET_ASSET & CONST.RESP_LAB_CLINICAL_ASSET & CONST.RESP_LAB_PH_ASSET),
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
        inlets=[CONST.ILINET_ASSET, CONST.RESP_LAB_CLINICAL_ASSET, CONST.RESP_LAB_PH_ASSET],
        multiple_outputs=True,
    )
    def resolve_pipeline_config(**context):
        """Pull the per-sheet S3 keys from the three asset events.

        Returns a flat dict keyed by sheet name (``f"{sheet}_keys"``,
        ``f"raw_{sheet}"``, ``f"norm_{sheet}"``, ``f"long_{sheet}"``) rather than
        nested per-sheet dicts, since nested XComArg indexing isn't supported.
        """
        events = context["triggering_asset_events"]
        for spec in CONST.SHEETS.values():
            print_asset_metadata(events, spec["asset"])

        sheet_keys = {
            sheet: get_asset_metadata(events, spec["asset"]).get("s3_keys") for sheet, spec in CONST.SHEETS.items()
        }
        if not sheet_keys["ilinet"]:
            raise AirflowFailException(
                "Expected non-empty 's3_keys' on the fluview ilinet asset. Check upstream asset events."
            )
        # Lab sheets only exist from issue 201839 onward; older issues emit those
        # two assets with an empty s3_keys, which pull_sheet handles as zero rows.
        sheet_keys = {sheet: keys or [] for sheet, keys in sheet_keys.items()}
        ilinet_keys = sheet_keys["ilinet"]

        # Table-name prefix + report timestamp from the first key's embedded ts
        # (fluview/<date>/<sheet>_<tier>_<YYYYMMDDTHHMMSS>.csv.gz).
        ts_match = re.search(r"(\d{8}T\d{6})", ilinet_keys[0])
        if ts_match is None:
            raise AirflowFailException(f"Could not parse a timestamp from key: {ilinet_keys[0]!r}")
        file_ts = ts_match.group(1).lower()
        report_ts_nominal = pendulum.from_format(ts_match.group(1), "YYYYMMDDTHHmmss").to_datetime_string()

        versioning_config = resolve_config_bundle(GLOBAL_CONST.VERSIONING_CONFIG, events, CONST.ILINET_ASSET, context)

        config = {
            "file_ts": file_ts,
            "report_ts_nominal": report_ts_nominal,
            "raw_file_name": ilinet_keys[0],
            "drop_temp_tables": context["params"]["drop_temp_tables"],
            "versioning_config": versioning_config,
        }
        for sheet in CONST.SHEETS:
            config[f"{sheet}_keys"] = sheet_keys[sheet]
            config[f"raw_{sheet}"] = f"{sheet}_raw_{file_ts}"
            config[f"norm_{sheet}"] = f"{sheet}_norm_{file_ts}"
            config[f"long_{sheet}"] = f"{sheet}_long_{file_ts}"
        return config

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    @task
    def pull(config: dict):
        # An empty key list still creates an empty (header-only) raw table, so
        # that sheet's branch runs to completion with zero rows.
        return load_sheets_to_pg(
            sheet_keys={s: config[f"{s}_keys"] for s in CONST.SHEETS},
            raw_tables={s: f"{CONST.PIPELINE_ID}.{config[f'raw_{s}']}" for s in CONST.SHEETS},
            s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
            aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
            postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        )

    def _run_for_each_sheet(sql_file: str, params_for, context):
        """Render one SQL file once per sheet against Postgres."""
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        for sheet, spec in CONST.SHEETS.items():
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/fluview/{sql_file}"),
                params={"source": CONST.PIPELINE_ID, **params_for(sheet, spec)},
                context=context,
            )

    @task
    def normalize(config: dict, **context):
        _run_for_each_sheet(
            "normalize_table.sql",
            lambda s, spec: {
                "from_table_name": config[f"raw_{s}"],
                "to_table_name": config[f"norm_{s}"],
                "value_columns": list(spec["signals"]),
            },
            context,
        )

    # Reconstruct full New York ('ny') from the CDC-split 'nyc' + 'ny_minus_nyc' parts,
    # directly on each sheet's normalized wide table: most columns are summed, rate
    # columns are recomputed as pooled ratios. Runs before the melt so the ny rows
    # it adds get carried into the long table like any other row.
    @task
    def reconstruct_ny(config: dict, **context):
        _run_for_each_sheet(
            "reconstruct_ny.sql",
            lambda s, spec: {
                "table_name": config[f"norm_{s}"],
                "fill_method": CONST.NY_FILL_METHOD,
                "sum_columns": spec["ny_sum_columns"],
                "rate_columns": spec["ny_rate_columns"],
                "null_columns": spec["ny_null_columns"],
            },
            context,
        )

    # Melts each sheet's normalized wide table (including any reconstructed ny
    # rows) straight into its long table -- one CREATE TABLE AS per sheet, no
    # separate create step.
    @task
    def melt_to_long(config: dict, **context):
        _run_for_each_sheet(
            "melt_to_long.sql",
            lambda s, spec: {
                "from_table_name": config[f"norm_{s}"],
                "to_table_name": config[f"long_{s}"],
                "signals": spec["signals"],
            },
            context,
        )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["file_ts"]
    )

    pulled = pull(config)
    normed = normalize(config)
    ny = reconstruct_ny(config)
    melted = melt_to_long(config)
    config >> create_schemas >> pulled >> normed >> ny >> melted

    # Each sheet gets its own versioned table in the shared fluview_versioned
    # schema (fluview_versioned.{ilinet,resp_lab_clinical,resp_lab_ph}), which is
    # what the cast-api sources fluview_ilinet / fluview_resp_lab_clinical /
    # fluview_resp_lab_ph point at. The versioning queue keys on
    # (dag_id, version_table_name), so the three version independently.
    for sheet, spec in CONST.SHEETS.items():
        versioning = make_versioning_tasks.override(group_id=f"{sheet}_versioning")(
            PG_CONN_ID=GLOBAL_CONST.PG_CONN_ID,
            DAG_ID=CONST.PIPELINE_ID,
            schema=CONST.VERSIONING_SCHEMA,
            source_table_name=config[f"long_{sheet}"],
            report_ts_nominal=config["report_ts_nominal"],
            raw_file_name=config["raw_file_name"],
            version_table_name=spec["version_table_name"],
            versioning_config=config["versioning_config"],
        )
        melted >> versioning["before"]
        versioning["after"] >> cleanup


fluview()

if __name__ == "__main__":
    fluview().test()
