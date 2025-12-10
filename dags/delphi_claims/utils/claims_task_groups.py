"""task groups for claims."""

import gzip
import tempfile
from pathlib import Path

import dags.delphi_claims.utils.constants as CONST
from airflow.decorators import task
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.sdk import Asset, task, task_group
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.helper_functions import get_asset, get_report_ts_actual
from dags.delphi_claims.utils.claims_tasks import (
    calc_seven_day_sum,
    censor_ratio_and_insert,
    create_normalized,
)

claims_asset = Asset(CONST.ASSET)


@task_group
def load_ftp_data_into_postgres(table_postfix):
    @task(inlets=[claims_asset])
    def create_new_table(table_postfix, **context):
        """only create new tables and ingest if the data doesn't already exist."""
        if get_asset(context["triggering_asset_events"], claims_asset, "table_pre-exists"):
            raise AirflowSkipException()
        else:
            pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
            pg_hook.run_template(
                sql=Path("include/sql/common/create_and_overwrite_tables.sql"),
                params={
                    "source": CONST.PIPELINE_ID,
                    "table_name": "raw_" + table_postfix,
                    "columns": CONST.SOURCE_COLTYPES,
                    "runtime_environment": "local",
                },
                context=context,
            )

    @task(inlets=[claims_asset])
    def get_chunk_filenames(triggering_asset_events):
        """pulling the filenames for different chunks out of the asset."""
        return get_asset(triggering_asset_events, claims_asset, "filenames")

    @task(inlets=[claims_asset], map_index_template="{{ filename }}")
    def migrate_ftp_to_postgres(table_postfix, filename, **context):
        # don't need to insert if the table already existed
        if get_asset(context["triggering_asset_events"], claims_asset, "table_pre-exists"):
            raise AirflowSkipException()
        # connections setup
        pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
        ssh_hook = SSHHook(ssh_conn_id=CONST.FTP_CONN_ID)
        paramiko_client = ssh_hook.get_conn()
        sftp_client = paramiko_client.open_sftp()
        sftp_client.chdir(CONST.FTP_ROOT_DIR)
        with tempfile.NamedTemporaryFile(suffix=".csv.gz", delete=True) as temp_gz:
            temp_gz_path = temp_gz.name
            sftp_client.get(filename, temp_gz_path)
            with gzip.open(temp_gz.name, mode="rt", encoding="utf-8", newline="\n") as f:
                pg_hook.write_csv_text_to_postgres2(
                    csv_reader=f,
                    postgres_table_name=CONST.PIPELINE_ID + "." + "raw_" + table_postfix,
                    # table creation/clearing is handled in `drop_and_create_load_tables`
                    mode="append",
                )

    create_load_tables = create_new_table(table_postfix)
    filenames = get_chunk_filenames()
    transfer_source = migrate_ftp_to_postgres.partial(table_postfix=table_postfix).expand(filename=filenames)
    # always make sure to create the tables before we load data
    create_load_tables >> transfer_source
    return {
        "before": create_load_tables,
        "after": transfer_source,
    }


@task_group
def process_county_or_hrr(geo_level, raw_geo_level, table_postfix):
    normalization = create_normalized.override(task_id=f"{geo_level}_create_normalized")(
        geo_level_col=raw_geo_level, geo_prefix=geo_level, table_postfix=table_postfix
    )
    seven_day_sum = calc_seven_day_sum.override(task_id=f"{geo_level}_calc_seven_day_sum")(
        geo_level=geo_level, table_postfix=normalization
    )

    @task(inlets=[claims_asset])
    def get_source(triggering_asset_events):
        return get_asset(triggering_asset_events, claims_asset, "source")

    source = get_source()
    normalization >> source
    insert_in_long_table = censor_ratio_and_insert.override(task_id=f"{geo_level}_censor_ratio_insert")(
        geo_level=geo_level,
        table_postfix=table_postfix,
        indicator_source=source,
    )
    normalization >> seven_day_sum >> insert_in_long_table

    return {
        "before": normalization,
        "normalized": normalization,
        "after": insert_in_long_table,
    }


@task_group
def process_other_geo(geo_level, table_postfix):
    geomapped = GeomapOperator(
        task_id=f"extract_{geo_level}_table",
        conn_id=CONST.PG_CONN_ID,
        rate_like=False,
        missing_fill_ave=False,
        source=CONST.PIPELINE_ID,
        from_table_name=f"county_{table_postfix}",
        to_table_name=f"{geo_level}_{table_postfix}",
        from_code="county",
        to_code=geo_level,
        data_col=CONST.DATA_COLUMNS,
        data_col_to=CONST.DATA_COLUMNS,
        group_by_cols=["time_value"],
        from_geo_col="geo_value",
        crosswalk_version_id=CONST.CROSSWALK_VERSION,
    )

    geo_7dsum = calc_seven_day_sum.override(task_id=f"{geo_level}_calc_seven_day_sum")(
        geo_level=geo_level, table_postfix=f"{geo_level}_{table_postfix}"
    )
    geomapped >> geo_7dsum

    @task(inlets=[claims_asset])
    def get_source(triggering_asset_events):
        return get_asset(triggering_asset_events, claims_asset, "source")

    source = get_source()
    geo_7dsum >> source
    insert_in_long_table = censor_ratio_and_insert.override(task_id=f"{geo_level}_censor_ratio_insert")(
        geo_level=geo_level,
        table_postfix=table_postfix,
        indicator_source=source,
    )
    geo_7dsum >> insert_in_long_table
    return {
        "before": geomapped,
        "after": insert_in_long_table,
    }


@task_group
def get_acquisition_group(long_table):
    @task(inlets=[claims_asset])
    def get_ds_nodash(triggering_asset_events):
        return get_asset(triggering_asset_events, claims_asset, "report_date")

    ds_nodash = get_ds_nodash()

    acquisition_task = AcquisitionOperator(
        postgres_conn_id=CONST.PG_CONN_ID,
        ssh_conn_id=CONST.ACQ_CONN_ID,
        cronicle_conn_id=CONST.CRON_CONN_ID,
        load_table=f"{CONST.PIPELINE_ID}.{long_table}",
        issue_date=ds_nodash,
        source="health_system_partners",
    )
    return {
        "before": ds_nodash,
        "after": acquisition_task,
    }


@task_group
def get_versioning_group(long_table: str, table_postfix: str):
    @task(inlets=[claims_asset])
    def get_source(triggering_asset_events):
        """should be either inpatient or outpatient."""
        return get_asset(triggering_asset_events, claims_asset, "source")

    @task(inlets=[claims_asset])
    def get_ingestion_date(triggering_asset_events):
        """The time the file says it was added to the ftp system."""
        return get_asset(triggering_asset_events, claims_asset, "date")

    source = get_source()
    ingestion_date = get_ingestion_date()
    report_ts_actual = get_report_ts_actual()
    # NOTE: these are separate task groups to use separate `max_active_tis_per_dag` settings!
    # If you make them the same task, inpatient will wait for outpatient to finish inserting, even though they're completely separate tables
    versioning_group_in = make_versioning_tasks.override(
        group_id="inpatient_versioning",
    )(
        PG_CONN_ID=CONST.PG_CONN_ID,
        DAG_ID=CONST.PIPELINE_ID,
        column_types={
            "signal": "VARCHAR(255)",
            "geo_type": "VARCHAR(255)",
            "geo_value": "VARCHAR(255)",
            "fill_method": "VARCHAR(255)",
            "time_value": "DATE",
            "value": "DOUBLE PRECISION",
        },
        primary_keys=["signal", "geo_type", "geo_value", "fill_method", "time_value"],
        source_table_name=long_table,
        value_column="value",
        # note that the file already contains more specific info about when the
        # file was ingested, so we're using that instead of the ts of the run.
        report_ts_nominal=ingestion_date,
        report_ts_actual=report_ts_actual,
        raw_file_name=table_postfix,
        sub_source=source,
        triggering_asset=claims_asset,
    )
    versioning_group_out = make_versioning_tasks.override(
        group_id="outpatient_versioning",
    )(
        PG_CONN_ID=CONST.PG_CONN_ID,
        DAG_ID=CONST.PIPELINE_ID,
        column_types={
            "signal": "VARCHAR(255)",
            "geo_type": "VARCHAR(255)",
            "geo_value": "VARCHAR(255)",
            "fill_method": "VARCHAR(255)",
            "time_value": "DATE",
            "value": "DOUBLE PRECISION",
        },
        primary_keys=["signal", "geo_type", "geo_value", "fill_method", "time_value"],
        source_table_name=long_table,
        value_column="value",
        # note that the file already contains more specific info about when the
        # file was ingested, so we're using that instead of the ts of the run.
        report_ts_nominal=ingestion_date,
        report_ts_actual=report_ts_actual,
        raw_file_name=table_postfix,
        sub_source=source,
        triggering_asset=claims_asset,
    )

    @task.branch
    def which_versioning_branch(source):
        if source == "inpatient_adm":
            return "get_versioning_group.inpatient_versioning"
        elif source == "outpatient_ov":
            return "get_versioning_group.outpatient_versioning"
        else:
            raise AirflowFailException(f"Unknown source: '{source}'. Expected 'inpatient_adm' or 'outpatient_dv'")

    branch = which_versioning_branch(source)
    branch >> versioning_group_in["before"]
    branch >> versioning_group_out["before"]
    source >> versioning_group_in["before"]
    source >> versioning_group_out["before"]
    return {
        "before": branch,
        "after": [versioning_group_out["after"], versioning_group_in["after"]],
    }
