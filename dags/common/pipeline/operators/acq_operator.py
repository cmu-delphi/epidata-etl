"copy data from postgres into csv files, transfer those csv's to the covidcast acquisition server, and then start the covidcast acquisition routine."

import datetime
import os
import secrets
from collections.abc import Sequence
from math import ceil

import pendulum
import structlog
from airflow.exceptions import AirflowSkipException
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.sdk import BaseOperator
from epiweeks import Week
from scp import SCPClient

DEBUG = True
nonce_len = 7

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")


class AcquisitionOperator(BaseOperator):
    """
    expects that either the data has already been collated into a load table as
    described in `include/sql/common/create_long_table.sql`, or there is a
    family of tables matching the following description that will be used to
    populate it:
      - tables are in a schema named f"{DAG_ID}", which matches the covidcast notion of "source"
      - tables are named in a pattern matching f"{signal}__{geo_type}__{issue}", using the covidcast notion of those three terms, seperated by double underscores
        - "issue" is equal to (and taken from) the DAG run's f"{ds_nodash}"  value
        - no other tables' names should follow the pattern of 3 strings delimited w/ "__", unless they are intended to be processed by this Operator
      - tables should have 3 columns for "date" (datetime/timestamp), "geo_value" (string, covidcast notion), and the payload "val" (float)

    Parameters
    ----------
    load_table: a source.table name. If None, we create a new load table using
    the logic above. Otherwise we assume that the named table has the correct
    format.

    issue_date: the date when this version was first available to access (ie,
    when the data was first "issued"). If None, set to be the context's
    `ds_nodash`.

    Returns
    -------
    None
    """

    template_fields: Sequence[str] = ("load_table", "issue_date", "source", "skip_flag")

    def __init__(
        self,
        postgres_conn_id: str,
        ssh_conn_id: str,
        cronicle_conn_id: str,
        *args,
        time_type: str = "day",
        issue_date: str | None = None,
        load_table: str | None = None,
        source: str | None = None,
        csv_dir: str | None = None,
        skip_flag: bool = False,
        **kwargs,
    ):
        self.postgres_conn_id = postgres_conn_id
        self.ssh_conn_id = ssh_conn_id
        # ssh Connection should be of `ssh` type with (optional) extra field "acq_dir_prefix" for path to recieve CSV files
        self.cronicle_conn_id = cronicle_conn_id
        # cronicle Connection should be of `http` type with extra fields "acq_event_id" (~11 char alpha string specifying cronicle event) and "api_key"

        # time_type should be either "day" or "week"
        self.time_type = time_type
        self.issue_date = issue_date
        self.load_table = load_table
        self.source = source
        self.csv_dir = csv_dir
        self.skip_flag = skip_flag

        if "task_id" not in kwargs:
            kwargs["task_id"] = "AcquisitionTask"

        self.logger = structlog.get_logger("acquisitionOperator")

        super().__init__(*args, **kwargs)

    def execute(self, **kwargs):
        ## create CSV files from data produced before this Task, transfer them to an "acquisition" machine, then start an acquisition job via Cronicle
        ##########
        # final full structure should look like this (w/ multiple CSV files) :
        #   ( "./acquisition_operator__scheduled_2025-09-01T12:00:00/issue_{issue:YYYYMMDD}/{source}/" +
        #     "{time_value:YYYYMMDD}_{geo_type}_{signal}.csv" )
        # filenames for weekly data should look like: "weekly_{time_value:YYYYWW}_{geo_type}_{signal}.csv"
        # TODO: should we put these in some specific scratch directory location, or is the local CWD ok?
        if self.skip_flag or os.getenv("SKIP_ACQUISITION_TASK", "false").lower() == "true":
            # TODO: consider using this instead of or in addition to the above: RUNTIME_ENVIRONMENT=="forecasting"
            raise AirflowSkipException("Skipping task due to SKIP_ACQUISITION_TASK==True.")

        # get run parameters:
        context = kwargs["context"]
        run_id = context["run_id"]
        # use context parameters for `source` and `issue_date` unless overridden in constructor:
        self.source = self.source or context["task_instance"].dag_id
        self.issue_date = self.issue_date or context["ds_nodash"]
        # generate unique identifier for this run, a string of `nonce_len` hexidecimal chars:
        nonce = secrets.token_hex(ceil(nonce_len / 2))[:nonce_len]

        # create local directories:
        base_dir = f"acquisition_operator__{self.source}__{run_id}__{nonce}"
        if not self.csv_dir:
            csv_dir = f"{base_dir}/issue_{self.issue_date}/beta_{self.source}"
            os.mkdir(base_dir)  # seperate call because it should fail if dir already exists
            os.makedirs(csv_dir)  # recursively creates ultimate CSV location directory
        else:
            csv_dir = self.csv_dir
        self.logger.info("Local CSV directory created", csv_dir=csv_dir)

        pg_conn = PostgresHook(self.postgres_conn_id).get_conn()
        with pg_conn:  # sets transaction boundary
            cursor = pg_conn.cursor()

            # if the data hasn't already been collated, do that
            if not self.load_table:
                self._collate_load_table(nonce, cursor)

            self._create_local_csv_files(csv_dir, cursor)

            if not DEBUG:
                # effectively remove the table created during _collate_load_table()
                # (which is good for housekeeping, but maybe not so good for debugging)
                pg_conn.rollback()
                self.logger.info("transaction rollback complete")
        pg_conn.close()

        if RUNTIME_ENVIRONMENT in ["local", "development"]:
            self.logger.warning(
                "local/development runtime environment detected, skipping file transfer and acquisition job trigger."
            )
        else:
            dest_dir = self._send_csv_files(base_dir)

            self._trigger_cronicle_job(dest_dir)

        self.logger.info("Acquisition Task complete")

    def _collate_load_table(self, nonce, cursor):
        # Create long table for this schema
        self.load_table = f"{self.source}.epidata_load_{self.issue_date}_{nonce}"
        # TODO: consider changing `time_value` to INTEGER type
        create_epidata_table = f"""
            DROP TABLE IF EXISTS {self.load_table};
            CREATE TABLE {self.load_table} (
                time_value VARCHAR NOT NULL,
                geo_type VARCHAR NOT NULL,
                geo_value VARCHAR NOT NULL,
                signal VARCHAR NOT NULL,
                value FLOAT
            );
            CREATE INDEX ON {self.load_table} (geo_type, signal, time_value);
        """
        cursor.execute(create_epidata_table)
        self.logger.info("Table created", table_name=self.load_table)

        # Get all of the tables in this schema that need to be concatenated
        tables_query = f"""
            SELECT
                table_name
            FROM information_schema.tables
            WHERE
            table_schema='{self.source}'
            AND table_name LIKE '%\\_\\_%\\_\\_{self.issue_date}';"""  # NOTE: underscores are escaped, otherwise they are used as single-char wildcards in sql LIKE
        cursor.execute(tables_query)
        tables = {table[0] for table in cursor.fetchall()}
        self.logger.info("Processing signal*geotype tables...", num_tables=len(tables))

        # Insert all of the tables into the long table
        for table in tables:
            signal, geo_type, _ = table.split("__")  # NOTE: empty var is redundant, same as `self.issue_date`
            insert_table = f"""
                INSERT INTO {self.load_table}
                SELECT
                    REPLACE(CAST(time_value AS VARCHAR), '-', '') as time_value,
                    '{geo_type}' as geo_type,
                    geo_value,
                    '{signal}' as signal,
                    val
                FROM {self.source}.{table}"""
            cursor.execute(insert_table)
        cursor.connection.commit()
        self.logger.info("Individual signal*geotype tables combined")

    def _create_local_csv_files(self, csv_dir, cursor):
        ## create local CSV files from DB contents

        cursor.execute(f"SELECT DISTINCT signal, geo_type FROM {self.load_table}")
        signals_geotypes = cursor.fetchall()

        cursor.execute(f"SELECT COUNT(DISTINCT time_value) FROM {self.load_table}")
        time_values_count = cursor.fetchone()[0]
        signals_count = len(
            {row[0] for row in signals_geotypes}
        )  # NOTE: set comprehension used here to get unique values for proper count
        g_types_count = len({row[1] for row in signals_geotypes})
        self.logger.info(
            "Creating output CSV files...", time_vals=time_values_count, signals=signals_count, geo_types=g_types_count
        )

        filecount = 0
        for signal, geo_type in signals_geotypes:
            cursor.execute(
                f"SELECT DISTINCT time_value FROM {self.load_table} WHERE signal='{signal}' AND geo_type='{geo_type}'"
            )
            time_values = [time[0] for time in cursor.fetchall()]
            for time_value in time_values:
                # produce CSV format as expected by delphi-epidata's "covidcast" acquisition process
                query = f"""
                    COPY
                    (SELECT
                        geo_value AS geo_id,
                        value AS val,
                        NULL AS se,
                        NULL AS sample_size
                    FROM {self.load_table}
                    WHERE
                    signal = '{signal}'
                    AND geo_type = '{geo_type}'
                    AND time_value = '{time_value}')
                    TO STDOUT WITH CSV HEADER;"""

                # convert time_value to 8-digit str, if necessary
                match type(time_value):
                    case pendulum.datetime | pendulum.date:
                        time_value = time_value.format("YYYYMMDD")
                    case datetime.datetime | datetime.date:
                        time_value = time_value.strftime("%Y%m%d")

                if self.time_type == "week":
                    # replace YYYYMMDD `time_value` with YYYYWW, and prepend "weekly_" to the CSV file name
                    # NOTE: this assumes only one day/date "`time_value`" from within a particular epiweek exists (per geo & signal)
                    #       or some data points can be lost, but that assumption is inherent in "week"-type signals.
                    time_value = f"weekly_{Week.fromdate(pendulum.from_format(time_value, 'YYYYMMDD'))}"
                    # TODO: this may not the best place to do this conversion,
                    #       an alternative is during the `load_table` population
                    #       but that happens in SQL and itll be harder to use the epiweeks library there.

                with open(f"{csv_dir}/{time_value}_{geo_type}_{signal}.csv", "w") as csv_file:
                    cursor.copy_expert(query, csv_file)
                filecount += 1
        self.logger.info("CSV files created", num_files=filecount)

    def _send_csv_files(self, base_dir):
        ## scp full directory structure to prod server:

        # TODO: maybe .tgz the dir first?  will have to decompress later. SSHHook uses compression by default: https://github.com/apache/airflow/blob/providers-ssh/4.1.3/providers/ssh/src/airflow/providers/ssh/hooks/ssh.py#L141
        ssh_hook = SSHHook(ssh_conn_id=self.ssh_conn_id)
        paramiko_client = ssh_hook.get_conn()
        scp_client = SCPClient(paramiko_client.get_transport())
        ssh_extra = ssh_hook.get_connection(ssh_hook.ssh_conn_id).extra_dejson
        if ssh_extra and "acq_dir_prefix" in ssh_extra and ssh_extra["acq_dir_prefix"]:
            pfx = ssh_extra["acq_dir_prefix"]
            if pfx[-1] != "/":
                pfx = pfx + "/"
            dest_dir = pfx + base_dir
        else:
            dest_dir = f"~{paramiko_client.username}/" + base_dir

        self.logger.info("Transferring CSV files...", remote_host=ssh_hook.remote_host, remote_dir=dest_dir)

        if DEBUG:
            import subprocess

            # a ~reasonable approximation of the total bytes we are about to send
            shell_cmd = subprocess.run(
                f'du -sk "{base_dir}"', shell=True, check=True, capture_output=True, encoding="utf-8"
            )
            total_kibytes = int(shell_cmd.stdout.split("\t")[0])

        start_time = pendulum.now()
        scp_client.put(base_dir, dest_dir, recursive=True)
        end_time = pendulum.now()
        elapsed_s = end_time.timestamp() - start_time.timestamp()

        if DEBUG:
            # "net" kibibytes per second (as opposed to "gross") because the transfer is (or should be) over a compressed channel
            self.logger.info(
                "SCP throughput metrics",
                total_bytes=1024 * total_kibytes,
                elapsed_s=elapsed_s,
                net_kibps=total_kibytes / elapsed_s,
            )

        paramiko_client.close()
        self.logger.info("CSV files transferred", elapsed_s=elapsed_s)
        # TODO: delete files?  i presume the working directory is erased when a worker exits, but that should probably be verified.

        return dest_dir

    def _trigger_cronicle_job(self, dest_dir):
        ## trigger Cronicle Acquisition job w/ arg/ref to new directory:

        # see: https://github.com/jhuckaby/Cronicle/blob/master/docs/APIReference.md#run_event
        cronicle_hook = HttpHook(http_conn_id=self.cronicle_conn_id)
        croni_conn = cronicle_hook.get_connection(cronicle_hook.http_conn_id)
        croni_extra = croni_conn.extra_dejson
        # got `acq_event_id` from: https://cronicle-prod-01.delphi.cmu.edu/#Schedule?sub=edit_event&id=emfljblgrit
        # got `api_key` from: https://cronicle-prod-01.delphi.cmu.edu/#Admin?sub=edit_api_key&id=kmfls0392jk
        resp = cronicle_hook.run(
            "api/app/run_event/v1",
            json={
                "id": croni_extra["acq_event_id"],
                "api_key": croni_extra["api_key"],
                "params": {"acq_path": dest_dir},
            },
        )
        resp_json = resp.json()
        self.logger.info(
            "Cronicle run_event request complete",
            status_code=resp.status_code,
            url=resp.url,
            dest_dir=dest_dir,
            acq_event_id=croni_extra["acq_event_id"],
            resp=resp_json,
        )
        if resp_json and "code" in resp_json and resp_json["code"] == 0:
            if "queue" in resp_json:
                self.logger.info(
                    "Cronicle trigger success (queued)",
                    position=resp_json["queue"],
                )
            else:
                self.logger.info(
                    "Cronicle trigger success (running)",
                    croni_job_uri=f"https://{croni_conn.host}/#JobDetails?id={resp_json['ids'][0]}",
                )
        else:
            self.logger.error("Cronicle trigger failure?!?!")
        cronicle_hook.check_response(resp)
        # TODO: edit script on Cronicle to properly use directory/path argument.
