"""NWSS wastewater pipeline."""

import re
from datetime import datetime
from itertools import product
from pathlib import Path

from airflow.sdk import dag, task, task_group
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nwss.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.helper_functions import (
    get_asset_metadata,
    log_rows,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
    run_sql,
)


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=datetime(2026, 2, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    max_active_runs=1000,
)
def nwss():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        source_type = asset_metadata.get("metadata", None)
        if source_type is None:
            raise AirflowFailException(
                "Expected 'metadata' field in asset metadata to determine source type, but it wasn't present. Check upstream asset events."
            )
        if source_type not in CONST.DATASET_MAPPING:
            raise AirflowFailException(
                f"{source_type} isn't one of the allowed prefixes: {list(CONST.DATASET_MAPPING.keys())}"
            )
        source_date = asset_metadata.get("source_date", None)
        if source_date is None:
            raise ValueError(
                "Expected 'source_date' field in asset metadata, but it wasn't present. Check upstream asset events."
            )

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        file_ts = re.search(r"(\d{8}T\d{6})", asset_metadata["filename"]).group(1).lower()
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "source_type": source_type,
            "pull_table_name": f"{source_type}_{file_ts}",
            "norm_table_name": f"{source_type}_norm_{file_ts}",
            "long_table_name": f"{source_type}_long_{file_ts}",
            "aux_data_table_name": f"{source_type}_details_{file_ts}",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()

    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    pull_nwss_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['pull_table_name']}",
        schema_types=None,
        mode="drop-create",
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        trigger_rule="none_failed_min_one_success",
    )

    @task
    def normalize_nwss_table(from_table_name, to_table_name, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        pg_hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater/normalize_wastewater_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "to_table_name": to_table_name,
                "from_table_name": from_table_name,
                "columns": CONST.ALL_NWSS_COLUMNS,
                "signal_columns": CONST.SIGNAL_COLUMNS,
            },
            context=context,
        )
        # pull_nwss_from_s3 is a shared S3ToPostgresOperator we don't modify,
        # so log the raw table's count here, at the start of the next pg_hook
        # task.
        log_rows(pg_hook, CONST.PIPELINE_ID, from_table_name, step="raw_loaded")
        log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step="normalized")

    normalize_table = normalize_nwss_table(config["pull_table_name"], config["norm_table_name"])

    @task
    def validate_normalized_data(pull_table_name, norm_table_name):
        """Fail if the normalized data has known categories of data quality issues.

        Checks:
        - pcr_target values with no signal mapping
        - INT/BOOLEAN values that pg_input_is_valid rejected and fell to NULL
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        messages = []

        # New pathogens added to the NWSS feed won't appear in our outputs until
        # PCR_TARGET_SIGNAL_MAP in constants.py is updated.
        present_pcr = {
            row[0]
            for row in pg_hook.get_records(
                f"SELECT DISTINCT pcr_target FROM {CONST.PIPELINE_ID}.{norm_table_name} WHERE pcr_target IS NOT NULL"
            )
        }
        unknown_pcr = present_pcr - CONST.PCR_TARGET_SIGNAL_MAP.keys()
        if unknown_pcr:
            messages.append(
                f"Unknown pcr_target values with no signal mapping: {sorted(unknown_pcr)}. "
                "Add them to PCR_TARGET_SIGNAL_MAP in constants.py."
            )

        # Check that no value was silently dropped to NULL during normalization.
        # This flags lab entry errors (e.g. 'yes' in a numeric field) that the
        # recovery logic in normalize_wastewater_table.sql doesn't yet handle.
        # The join through samples is needed because the raw table only has the
        # sample_id UUID, not the integer surrogate used in the norm table.
        typed_cols = [col for col, dtype in CONST.ALL_NWSS_COLUMNS.items() if dtype.upper() in ("INT", "BOOLEAN")]
        type_failures = {}
        for col in typed_cols:
            rows = pg_hook.get_records(f"""
                SELECT DISTINCT raw.{col}
                FROM {CONST.PIPELINE_ID}.{norm_table_name} norm
                JOIN {CONST.PIPELINE_ID}.samples s ON s.id = norm.sample_index
                JOIN {CONST.PIPELINE_ID}.{pull_table_name} raw
                  ON raw.sample_id = s.sample_id
                 AND raw.record_id = norm.record_id
                WHERE norm.{col} IS NULL
                  AND raw.{col} IS NOT NULL
                  AND raw.{col} != ''
                  AND LOWER(TRIM(raw.{col})) NOT IN ('not tested')
            """)
            if rows:
                type_failures[col] = sorted(row[0] for row in rows)
        if type_failures:
            messages.append(
                f"INT/BOOLEAN values coerced to NULL during normalization: {type_failures}. "
                "Add explicit handling in normalize_wastewater_table.sql."
            )

        if messages:
            raise AirflowFailException(" | ".join(messages))

    @task(trigger_rule="all_done")
    def dont_mark_dag_as_failure_task():
        """Absorb a validate_normalized_data failure.

        trigger_rule="all_done" makes this task succeed either way, so a failed
        validation is visible on its own task without failing the DAG run.
        """
        pass

    @task_group()
    def process_signal_tasks(from_table_name, to_table_name, aux_data_table_name, source_date_str):
        create_long_table = run_sql.override(task_id="create_long_table")(
            conn_id=GLOBAL_CONST.PG_CONN_ID,
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "table_name": to_table_name,
                "columns": CONST.SIGNAL_LONG_TABLE_COLUMNS,
                "overwrite": True,
                "primary_keys": CONST.LONG_TABLE_PK,
            },
        )

        create_aux_data_table = run_sql.override(task_id="create_aux_data_table")(
            conn_id=GLOBAL_CONST.PG_CONN_ID,
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "table_name": aux_data_table_name,
                "columns": CONST.AUX_DATA_COLUMNS,
                "overwrite": True,
                "primary_keys": CONST.AUX_DATA_PK,
            },
        )

        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

        @task(pool="postgres_pool")
        def parse_signal_data(from_table_name, to_table_name, source_date_str, geo_signal_combo, **context):
            geo, signal = geo_signal_combo
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater/parse_signal_data.sql"),
                params={
                    "pipeline_id": CONST.PIPELINE_ID,
                    "to_table_name": to_table_name,
                    "from_table_name": from_table_name,
                    "geo_type": geo,
                    "geo_col": CONST.GEOS[geo],
                    "time_col": CONST.DATE_COLUMN_NAME,
                    "signal": f"{signal}",
                    "source_date_str": source_date_str,
                    "unique_cols": CONST.LONG_TABLE_PK,
                    "pcr_target_map": CONST.PCR_TARGET_SIGNAL_MAP,
                },
                context=context,
            )
            # to_table_name is cumulative across every expanded geo/signal
            # combo, so each instance's count reflects the running total after
            # this combo's insert.
            log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step=f"long_{geo}_{signal}")

        insert_long_table = parse_signal_data.partial(
            from_table_name=from_table_name,
            to_table_name=to_table_name,
            source_date_str=source_date_str,
        ).expand(geo_signal_combo=list(product(CONST.GEOS.keys(), CONST.SIGNAL_COLUMNS)))

        create_long_table >> insert_long_table

        @task(pool="postgres_pool")
        def populate_aux_data(from_table_name, to_table_name, **context):
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater/parse_aux_data.sql"),
                params={
                    "pipeline_id": CONST.PIPELINE_ID,
                    "to_table_name": to_table_name,
                    "from_table_name": from_table_name,
                    "geo_col": CONST.GEOS["sewershed"],
                    "time_col": CONST.DATE_COLUMN_NAME,
                    "value_columns": CONST.AUX_DATA_VALUE_COLUMNS_TYPED,
                },
                context=context,
            )
            log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step="aux_data")

        populate_details_task = populate_aux_data(from_table_name=from_table_name, to_table_name=aux_data_table_name)
        create_aux_data_table >> populate_details_task

    data_validation = validate_normalized_data(config["pull_table_name"], config["norm_table_name"])
    dont_mark_dag_as_failure = dont_mark_dag_as_failure_task()

    process_tasks = process_signal_tasks(
        from_table_name=config["norm_table_name"],
        to_table_name=config["long_table_name"],
        aux_data_table_name=config["aux_data_table_name"],
        source_date_str=config["source_date"],
    )

    signal_versioning_tasks = make_versioning_tasks.override(group_id="signal_versioning")(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.SIGNAL_VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["source_date"],
        raw_file_name=config["filename"],
        version_table_name="main",
        versioning_config=config["versioning_config"],
    )

    aux_data_versioning_tasks = make_versioning_tasks.override(group_id="aux_data_versioning")(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.AUX_DATA_VERSIONING_SCHEMA,
        source_table_name=config["aux_data_table_name"],
        report_ts_nominal=config["source_date"],
        raw_file_name=config["filename"],
        version_table_name="aux_data",
        versioning_config=config["versioning_config"],
    )

    sewershed_crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)

    build_sewershed_crosswalk = run_sql.override(task_id="build_sewershed_crosswalk")(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater/build_sewershed_crosswalk.sql"),
        params={"crosswalk_table_name": sewershed_crosswalk_table_name},
    )

    # Explicit table list because flu_ is a prefix of flu_h5_, so substring
    # matching by date would have flu_ runs delete temp tables for flu_h5_ runs.
    @task
    def drop_temp_tables_task(cleanup, pull_table_name, norm_table_name, long_table_name, aux_data_table_name):
        if not cleanup:
            return
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        tables_to_drop = [pull_table_name, norm_table_name, long_table_name, aux_data_table_name]
        for table_name in tables_to_drop:
            pg_hook.run_locked(
                check_sql=f"SELECT 1 WHERE to_regclass('{CONST.PIPELINE_ID}.{table_name}') IS NULL",
                ddl_sql=f"""
                    SELECT pg_advisory_xact_lock(hashtext('drop_table:{CONST.PIPELINE_ID}.{table_name}'));
                    DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name} CASCADE
                """,
                name=f"drop {CONST.PIPELINE_ID}.{table_name}",
            )

    upsert_sewershed_population = run_sql.override(task_id="upsert_sewershed_population")(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql=Path(GLOBAL_CONST.UPSERT_SEWERSHED_POPULATION_SQL),
        params={
            "table_name": GLOBAL_CONST.SEWERSHED_POPULATION_TABLE,
            "from_table": f"{CONST.PIPELINE_ID}.{config['aux_data_table_name']}",
            "site_expr": "geo_value",
            "date_expr": "time_value",
            "pop_expr": "population_served",
            "source": CONST.PIPELINE_ID,
        },
    )

    cleanup = drop_temp_tables_task(
        config["drop_temp_tables"],
        config["pull_table_name"],
        config["norm_table_name"],
        config["long_table_name"],
        config["aux_data_table_name"],
    )

    config >> create_schemas >> pull_nwss_from_s3 >> normalize_table >> [data_validation, process_tasks]
    data_validation >> dont_mark_dag_as_failure
    process_tasks >> [signal_versioning_tasks["after"], aux_data_versioning_tasks["after"]]
    process_tasks >> upsert_sewershed_population >> cleanup
    signal_versioning_tasks["after"] >> cleanup
    ensure_aux_data_filter_indices = run_sql.override(task_id="ensure_aux_data_filter_indices")(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater/aux_data_filter_indices.sql"),
        params={},
    )

    aux_data_versioning_tasks["after"] >> ensure_aux_data_filter_indices >> [cleanup, build_sewershed_crosswalk]


nwss()
