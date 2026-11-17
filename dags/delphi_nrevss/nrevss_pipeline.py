"""NREVSS socrata indicator pipeline."""

import re
from datetime import datetime
from itertools import groupby
from pathlib import Path

from airflow.sdk import dag, task, task_group
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nrevss.utils.constants as CONST
from dags.common.core.queue_ts import nominal_ts_from_key
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.derived import fill_method_for_geo
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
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
    tags=[GLOBAL_CONST.TAG_DATA_PIPELINE, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nrevss",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
    ],
    max_active_runs=1000,
)
def nrevss():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        source_date = asset_metadata.get("source_date")
        if source_date is None:
            raise AirflowFailException(
                "Expected 'source_date' in asset metadata but it wasn't present. Check upstream asset events."
            )
        filename = asset_metadata.get("filename")
        if filename is None:
            raise AirflowFailException(
                "Expected 'filename' in asset metadata but it wasn't present. Check upstream asset events."
            )
        # Use the per-file timestamp (not source_date) as the table-name prefix
        # so multiple files sharing a source_date don't collide on table names.
        file_ts = re.search(r"(\d{8}T\d{6})", filename).group(1).lower()

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "report_ts_nominal": nominal_ts_from_key(filename),
            "pull_table_name": f"{CONST.PIPELINE_ID}_{file_ts}",
            "norm_table_name": f"{CONST.PIPELINE_ID}_norm_{file_ts}",
            "long_table_name": f"{CONST.PIPELINE_ID}_long_{file_ts}",
            "wma_table_name": f"{CONST.PIPELINE_ID}_3wav_{file_ts}",
            "weekly_table_name": f"{CONST.PIPELINE_ID}_weekly_{file_ts}",
            "processed_table_name": f"{CONST.PIPELINE_ID}_processed_{file_ts}",
            "versioning_config": versioning_config,
        }

    @task
    def derive_weekly_from_3wma(norm_table_name, weekly_table_name, **context):
        """Estimate state-level weekly `tests_est` and `pct_positive_est` from
        the 3-week centered moving averages using smoothing assumptions. Writes to a
        staging table that `join_results` joins into `processed_table_name` as distinct
        estimate signals (leaving raw Tests and Percent_pos as reported by CDC).
        Censored ('*') `tests_3wma` weeks are filled by interpolation only as input to the
        estimate, so runs aren't split; the filled averages are never stored or published.
        See dags/delphi_nrevss/utils/deconvolve.py for details."""
        import polars as pl

        from dags.delphi_nrevss.utils.deconvolve import estimate_all_runs, fill_suppressed

        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        rows = pg_hook.get_records(
            f"""SELECT geo_value, pathogen, time_value, tests_3wma, percent_pos_3wma, tests_3wma_suppressed
                FROM {CONST.PIPELINE_ID}.{norm_table_name}
                WHERE geo_type = 'state'
                ORDER BY geo_value, pathogen, time_value"""
        )
        out = []
        for (geo, pathogen), grp in groupby(rows, key=lambda r: (r[0], r[1])):
            grp = list(grp)
            times = [r[2] for r in grp]
            tests = estimate_all_runs(times, fill_suppressed(times, [r[3] for r in grp], [r[5] for r in grp]))
            pct = estimate_all_runs(times, [r[4] for r in grp])
            for t, te, pe in zip(times, tests, pct):
                # Estimates can overshoot near sharp changes and leave float noise;
                # clamp to valid ranges and round to the source's own 2 decimals.
                te = None if te is None else round(max(te, 0.0), 2)
                pe = None if pe is None else round(min(max(pe, 0.0), 100.0), 2)
                if te is not None or pe is not None:
                    out.append((geo, pathogen, t, te, pe))
        df = pl.DataFrame(
            out,
            schema={
                "geo_value": pl.Utf8,
                "pathogen": pl.Utf8,
                "time_value": pl.Date,
                "tests_est": pl.Float64,
                "pct_positive_est": pl.Float64,
            },
            orient="row",
        )
        pg_hook.write_polars_df_to_postgres(
            df,
            f"{CONST.PIPELINE_ID}.{weekly_table_name}",
            schema_types={
                "geo_value": "TEXT",
                "pathogen": "TEXT",
                "time_value": "DATE",
                "tests_est": "DOUBLE PRECISION",
                "pct_positive_est": "DOUBLE PRECISION",
            },
            mode="drop-create",
        )

    @task
    def geomap_census(norm_table_name, weekly_table_name, processed_table_name, crosswalk_table_name, **context):
        """Aggregate state values up to census regions/divisions with the geomapper
        and insert them into the processed table. Missing states are imputed with the
        local average (`ave`), so every census row is derived (docs/DERIVED.md).

        `positive_tests_est` is derived inline (`tests_est*pct_positive_est/100`) only so that
        `pct_positive_est` can be recomputed from the summed counts.
        Census `pct_positive_3wav` is a population-weighted average (rate-like, as in NHSN)
        too."""
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        long_input = f"{weekly_table_name}_long"
        staging = f"{weekly_table_name}_geomap"
        pct_staging = f"{weekly_table_name}_pct_geomap"
        w, n = f"{CONST.PIPELINE_ID}.{weekly_table_name}", f"{CONST.PIPELINE_ID}.{norm_table_name}"
        statements = [
            f"""
            drop table if exists {CONST.PIPELINE_ID}.{long_input};
            create table {CONST.PIPELINE_ID}.{long_input} as
            select * from (
                select geo_value, pathogen, time_value, 'tests_est' as col, tests_est as value from {w}
                union all
                select geo_value, pathogen, time_value, 'positive_tests_est', tests_est * pct_positive_est / 100.0 from {w}
                union all
                select geo_value, pathogen, time_value, 'tests_3wma', tests_3wma from {n} where geo_type = 'state'
                union all
                select geo_value, pathogen, time_value, 'detections_5wma', detections_5wma from {n} where geo_type = 'state'
            ) s
            where value is not null;
            """
        ]
        for geo in CONST.CENSUS_GEOS:
            fill_method = fill_method_for_geo(geo, CONST.SOURCE_GEOS)
            statements.append(
                run_geomap(
                    pg_hook=pg_hook,
                    context=context,
                    source=CONST.PIPELINE_ID,
                    rate_like=False,
                    missing_fill_ave=True,
                    from_table_name=long_input,
                    to_table_name=staging,
                    from_code="state",
                    to_code=geo,
                    data_col="value",
                    group_by_cols=["pathogen", "time_value", "col"],
                    crosswalk_table_name=crosswalk_table_name,
                    from_geo_col="geo_value",
                    return_sql=True,
                )
            )
            statements.append(
                f"""
                insert into {CONST.PIPELINE_ID}.{processed_table_name}
                    (geo_type, geo_value, pathogen, time_value, fill_method,
                     tests_est, pct_positive_est, tests_3wma, detections_5wma)
                select '{geo}', geo_value, pathogen, time_value, '{fill_method}',
                       round(tests_est::numeric, 2),
                       case when tests_est > 0
                            then round(least(greatest(positive_tests_est / tests_est * 100, 0), 100)::numeric, 2)
                            end,
                       round(tests_3wma::numeric, 2),
                       round(detections_5wma::numeric, 2)
                from (
                    select geo_value, pathogen, time_value,
                           max(value) filter (where col = 'tests_est') as tests_est,
                           max(value) filter (where col = 'positive_tests_est') as positive_tests_est,
                           max(value) filter (where col = 'tests_3wma') as tests_3wma,
                           max(value) filter (where col = 'detections_5wma') as detections_5wma
                    from {CONST.PIPELINE_ID}.{staging}
                    group by geo_value, pathogen, time_value
                ) s;
                """
            )
            statements.append(
                run_geomap(
                    pg_hook=pg_hook,
                    context=context,
                    source=CONST.PIPELINE_ID,
                    rate_like=True,
                    missing_fill_ave=True,
                    from_table_name=norm_table_name,
                    to_table_name=pct_staging,
                    from_code="state",
                    to_code=geo,
                    data_col="percent_pos_3wma",
                    group_by_cols=["pathogen", "time_value"],
                    crosswalk_table_name=crosswalk_table_name,
                    filter_conditions="data_table.geo_type = 'state'",
                    from_geo_col="geo_value",
                    return_sql=True,
                )
            )
            statements.append(
                f"""
                insert into {CONST.PIPELINE_ID}.{processed_table_name}
                    (geo_type, geo_value, pathogen, time_value, fill_method, percent_pos_3wma)
                select '{geo}', geo_value, pathogen, time_value, '{fill_method}',
                       round(least(greatest(value, 0), 100)::numeric, 2)
                from {CONST.PIPELINE_ID}.{pct_staging};
                """
            )
        statements.append(
            f"drop table if exists {CONST.PIPELINE_ID}.{staging}; drop table if exists {CONST.PIPELINE_ID}.{long_input};"
            f" drop table if exists {CONST.PIPELINE_ID}.{pct_staging};"
        )
        pg_hook.run("\n".join(statements))

        # Each geo must carry exactly one label: 'source' iff the source reports it.
        for geo_type, fill_method in pg_hook.get_records(
            f"select distinct geo_type, fill_method from {CONST.PIPELINE_ID}.{processed_table_name}"
        ):
            if (fill_method == "source") != (geo_type in CONST.SOURCE_GEOS):
                raise ValueError(f"unexpected fill_method {fill_method!r} for geo_type {geo_type!r}")

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    create_long_table = run_sql.override(task_id="create_long_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["long_table_name"],
            "columns": CONST.LONG_TABLE_COLUMNS,
            "overwrite": True,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
        },
    )

    pull_nrevss_from_s3 = S3ToPostgresOperator(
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

    normalize_table = run_sql.override(task_id=f"normalize_{CONST.PIPELINE_ID}_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nrevss/normalize_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "to_table_name": config["norm_table_name"],
            "from_table_name": config["pull_table_name"],
            "columns": CONST.CSV_COLUMNS,
            "signal_columns": list(CONST.SIGNAL_COLUMNS.keys()),
            "time_column": CONST.DATE_COLUMN_NAME,
            "suppressed_flag_columns": ["Tests_3wma"],
        },
    )

    @task_group
    def calculate_3wma_positive():
        smoothed_col = "positive_tests_3wav"
        # NREVSS reports weekly, so period_days=7 with window_periods=3 is a
        # trailing 3-week window and min_required=1 tolerates 2 missing weeks.
        generate_3wma = run_sql.override(task_id=f"calculate_3_week_positive_{CONST.PIPELINE_ID}_table")(
            Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/smooth_long_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": config["norm_table_name"],
                "to_table_name": config["wma_table_name"],
                "partition_cols": ["geo_value", "pathogen"],
                "value_col": "Detections",
                "agg": "avg",
                "period_days": 7,
                "window_periods": 3,
                "min_required": 1,
            },
        )
        derive_weekly = derive_weekly_from_3wma(config["norm_table_name"], config["weekly_table_name"])
        join_results = run_sql.override(task_id="join_results")(
            f"""
                drop table if exists {CONST.PIPELINE_ID}.{config["processed_table_name"]};
                create table {CONST.PIPELINE_ID}.{config["processed_table_name"]} as
                select source.*,
                       'source'::text AS fill_method,
                       _3wma.Detections AS {smoothed_col},
                       w.tests_est,
                       w.pct_positive_est
                from {CONST.PIPELINE_ID}.{config["norm_table_name"]} source
                left join {CONST.PIPELINE_ID}.{config["wma_table_name"]} _3wma
                    on source.geo_value = _3wma.geo_value and source.time_value = _3wma.time_value
                    and source.pathogen = _3wma.pathogen
                left join {CONST.PIPELINE_ID}.{config["weekly_table_name"]} w
                    on source.geo_value = w.geo_value and source.time_value = w.time_value
                    and source.pathogen = w.pathogen and source.geo_type = 'state';
            """,
            params={},
        )
        [generate_3wma, derive_weekly] >> join_results

    calculate_3wma = calculate_3wma_positive()

    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)
    geomap_census_task = geomap_census(
        config["norm_table_name"], config["weekly_table_name"], config["processed_table_name"], crosswalk_table_name
    )

    @task
    def log_load_rowcounts(pull_table_name, norm_table_name, wma_table_name, processed_table_name, **context):
        """Log row counts for the tables the shared `run_sql` tasks above write.

        `run_sql` is generic and cannot log inline, so all four counts land here
        in one task instead of once per expanded process_signal instance.

        Runs after geomap_census so the "processed" count reflects the final
        table (state + census rows) rather than racing the census inserts.

        The table names must arrive as task arguments, not as closure reads of
        `config`. Airflow only resolves XComArgs it sees in a task's arguments,
        so a closure read would reach Postgres as unrendered Jinja.
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        log_rows(pg_hook, CONST.PIPELINE_ID, pull_table_name, step="raw_loaded")
        log_rows(pg_hook, CONST.PIPELINE_ID, norm_table_name, step="normalized")
        log_rows(pg_hook, CONST.PIPELINE_ID, wma_table_name, step="3wma")
        log_rows(pg_hook, CONST.PIPELINE_ID, processed_table_name, step="processed")

    log_counts = log_load_rowcounts(
        pull_table_name=config["pull_table_name"],
        norm_table_name=config["norm_table_name"],
        wma_table_name=config["wma_table_name"],
        processed_table_name=config["processed_table_name"],
    )

    @task_group
    def process_signal_tasks():
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

        @task
        def process_signal(signal, long_table_name, **context):
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nrevss/insert_signal.sql"),
                params={
                    "pipeline_id": CONST.PIPELINE_ID,
                    "to_table_name": config["long_table_name"],
                    "from_table_name": config["processed_table_name"],
                    "columns": list(CONST.LONG_TABLE_COLUMNS.keys()),
                    "signal": f"{signal}",
                    "signal_aliases": CONST.SIGNAL_COLUMNS,
                    "signal_derived": signal in CONST.DERIVED_SIGNALS,
                    "pathogen_aliases": CONST.PATHOGEN_ALIASES,
                    "unique_cols": CONST.LONG_TABLE_PRIMARY_KEYS,
                },
                context=context,
            )
            # The long table is cumulative across expanded signal instances, so
            # this count is the running total after this signal's insert.
            # long_table_name arrives via partial() rather than a closure read of
            # config so Airflow resolves the XComArg; the params above are safe
            # because render_sql renders param values.
            log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step=f"long_{signal}")

        process_signal.partial(long_table_name=config["long_table_name"]).expand(
            signal=[s for s in CONST.SIGNAL_COLUMNS if s not in CONST.RESTRICTED_SIGNALS]
        )

    process_signals = process_signal_tasks()
    versioning_tasks = make_versioning_tasks(
        PG_CONN_ID=GLOBAL_CONST.PG_CONN_ID,
        DAG_ID=CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["report_ts_nominal"],
        raw_file_name=config["filename"],
        versioning_config=config["versioning_config"],
    )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["file_ts"]
    )

    config >> create_schemas >> [create_long_table, pull_nrevss_from_s3]
    pull_nrevss_from_s3 >> normalize_table >> calculate_3wma
    # Census rows are geomapped from the state weekly values into the processed
    # table, so they must land before process_signals (and the rowcount log) reads it.
    calculate_3wma >> geomap_census_task >> log_counts
    [create_long_table, log_counts] >> process_signals
    process_signals >> versioning_tasks["before"] >> versioning_tasks["after"] >> cleanup


nrevss()
