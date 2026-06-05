"""task groups for claims."""

from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import task, task_group

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.asset.utils.data_loading import load_from_sftp_to_postgres
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import GeomapOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.delphi_claims_data.utils.claims_tasks import (
    calc_seven_day_sum,
    censor_ratio_and_insert,
    create_normalized,
)


@task
def load_ftp_data_into_postgres(source_timestamp_key, filenames, overwrite_flag):
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    table_exists = pg_hook.get_records(
        f"""SELECT EXISTS (
            SELECT FROM information_schema.tables
            WHERE table_schema = '{CONST.PIPELINE_ID}'
            AND table_name = 'raw_{source_timestamp_key}'
        );"""
    )[0][0]
    if table_exists and not overwrite_flag:
        raise AirflowSkipException()

    table_name = f"{CONST.PIPELINE_ID}.raw_{source_timestamp_key}"
    for i, filename in enumerate(filenames):
        if i == 0:
            mode = "drop-create" if overwrite_flag else "create"
        else:
            mode = "append"
        print(f"Loading file {filename} into table {table_name} with mode={mode}")
        load_from_sftp_to_postgres(
            CONST.FTP_CONN_ID,
            GLOBAL_CONST.PG_CONN_ID,
            CONST.FTP_ROOT_DIR,
            filename,
            table_name,
            mode=mode,
            schema_types=CONST.SOURCE_COLTYPES,
            ignore_errors=True,
        )


@task_group
def process_county_or_hrr(geo_level, raw_geo_level, source_timestamp_key, source, report_date):
    normalized_table_name = create_normalized.override(task_id=f"{geo_level}_create_normalized")(
        geo_level_col=raw_geo_level,
        geo_prefix=geo_level,
        source_timestamp_key=source_timestamp_key,
        report_date=report_date,
    )
    seven_day_sum = calc_seven_day_sum.override(task_id=f"{geo_level}_calc_seven_day_sum")(
        source_timestamp_key=normalized_table_name
    )
    insert_in_long_table = censor_ratio_and_insert.override(task_id=f"{geo_level}_censor_ratio_insert")(
        geo_level=geo_level,
        source_timestamp_key=source_timestamp_key,
        indicator_source=source,
    )
    normalized_table_name >> seven_day_sum >> insert_in_long_table

    return {
        "before": normalized_table_name,
        "normalized": normalized_table_name,
        "after": insert_in_long_table,
    }


@task_group
def process_other_geo(geo_level, source_timestamp_key, source, crosswalk_table_name):
    geomapped = GeomapOperator(
        task_id=f"extract_{geo_level}_table",
        conn_id=GLOBAL_CONST.PG_CONN_ID,
        rate_like=False,
        missing_fill_ave=False,
        source=CONST.PIPELINE_ID,
        from_table_name=f"county_{source_timestamp_key}",
        to_table_name=f"{geo_level}_{source_timestamp_key}",
        from_code="county",
        to_code=geo_level,
        data_col=CONST.DATA_COLUMNS,
        data_col_to=CONST.DATA_COLUMNS,
        group_by_cols=["time_value"],
        from_geo_col="geo_value",
        crosswalk_table_name=crosswalk_table_name,
    )

    geo_7dsum = calc_seven_day_sum.override(task_id=f"{geo_level}_calc_seven_day_sum")(
        geo_level=geo_level, source_timestamp_key=f"{geo_level}_{source_timestamp_key}"
    )
    geomapped >> geo_7dsum

    insert_in_long_table = censor_ratio_and_insert.override(task_id=f"{geo_level}_censor_ratio_insert")(
        geo_level=geo_level,
        source_timestamp_key=source_timestamp_key,
        indicator_source=source,
    )
    geo_7dsum >> insert_in_long_table
    return {
        "before": geomapped,
        "after": insert_in_long_table,
    }


@task_group
def get_versioning_group(
    long_table: str,
    source_timestamp_key: str,
    report_date: str,
    source: str,
    versioning_config: dict,
):
    # NOTE: these are separate task groups to use separate `max_active_tis_per_dag` settings!
    # If you make them the same task, inpatient will wait for outpatient to finish inserting, even though they're completely separate tables
    versioning_group_in = make_versioning_tasks.override(
        group_id="inpatient_versioning",
    )(
        PG_CONN_ID=GLOBAL_CONST.PG_CONN_ID,
        DAG_ID=CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=long_table,
        report_ts_nominal=report_date,
        raw_file_name=source_timestamp_key,
        version_table_name="inpatient_adm",
        versioning_config=versioning_config,
    )
    versioning_group_out = make_versioning_tasks.override(
        group_id="outpatient_versioning",
    )(
        PG_CONN_ID=GLOBAL_CONST.PG_CONN_ID,
        DAG_ID=CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=long_table,
        report_ts_nominal=report_date,
        raw_file_name=source_timestamp_key,
        version_table_name="outpatient_ov",
        versioning_config=versioning_config,
    )

    @task.branch
    def which_versioning_branch(source):
        if source == "inpatient_adm":
            return "get_versioning_group.inpatient_versioning"
        elif source == "outpatient_ov":
            return "get_versioning_group.outpatient_versioning"
        else:
            raise AirflowFailException(f"Unknown source: '{source}'. Expected 'inpatient_adm' or 'outpatient_ov'")

    branch = which_versioning_branch(source)
    branch >> versioning_group_in["before"]
    branch >> versioning_group_out["before"]
    return {
        "before": branch,
        "after": [versioning_group_out["after"], versioning_group_in["after"]],
    }
