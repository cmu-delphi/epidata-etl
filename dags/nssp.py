import datetime
import pendulum
import os
import us
from sodapy import Socrata
import pandas as pd
import numpy as np
import requests
import logging
from nancodes import add_default_nancodes
from export import create_export_csv
from geomap import GeoMapper
from sqlalchemy import create_engine
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from psycopg2.extras import execute_values
from dotenv import load_dotenv
load_dotenv()

SOCRATA_TOKEN = os.getenv("SOCRATA_TOKEN")
logger = logging.getLogger(__name__)

GEOS = [
    "hrr",
    "msa",
    "nation",
    "state",
    "county",
    "hhs",
]

SIGNALS_MAP = {
    "percent_visits_covid": "pct_ed_visits_covid",
    "percent_visits_influenza": "pct_ed_visits_influenza",
    "percent_visits_rsv": "pct_ed_visits_rsv",
    "percent_visits_combined": "pct_ed_visits_combined",
    "percent_visits_smoothed_covid": "smoothed_pct_ed_visits_covid",
    "percent_visits_smoothed_1": "smoothed_pct_ed_visits_influenza",
    "percent_visits_smoothed_rsv": "smoothed_pct_ed_visits_rsv",
    "percent_visits_smoothed": "smoothed_pct_ed_visits_combined",
}

SIGNALS = [val for (key, val) in SIGNALS_MAP.items()]
NEWLINE = "\n"
AUXILIARY_COLS = [
    "se",
    "sample_size",
    "missing_val",
    "missing_se",
    "missing_sample_size",
]
CSV_COLS = ["geo_id", "val"] + AUXILIARY_COLS

TYPE_DICT = {key: float for key in SIGNALS}
TYPE_DICT.update(
    {
        "timestamp": "datetime64[ns]",
        "geography": str,
        "county": str,
        "fips": str,
    }
)
def add_needed_columns(df, col_names=None):
    """Short util to add expected columns not found in the dataset."""
    if col_names is None:
        col_names = AUXILIARY_COLS

    for col_name in col_names:
        df[col_name] = np.nan
    df = add_default_nancodes(df)
    return df

@dag(
    dag_id="nssp",
    schedule_interval="0 0 * * *",
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    dagrun_timeout=datetime.timedelta(minutes=120),
)
def NSSP():
    create_nssp_table = SQLExecuteQueryOperator(
        task_id="create_nssp_table",
        conn_id="tutorial_pg_conn",
        sql="""
            CREATE TABLE IF NOT EXISTS epimetric_fake (
                time_value int,
                signal text,
                geo_type text,
                geo_id text,
                val double precision,
                se double precision,
                sample_size double precision,
                missing_val text,
                missing_se text,
                missing_sample_size text,
                issue int
            );
        """,
    )

    @task
    def pull():
        '''
            Pull data from the CDC API
            Then stash content to stash/raw_data_backups/data.csv
        '''
        # NOTE: configure this as appropriate for your airflow environment
        client = Socrata("data.cdc.gov", SOCRATA_TOKEN)
        results = []
        offset = 0
        limit = 50000  # maximum limit allowed by SODA 2.0
        while True:
            page = client.get("rdmq-nq56", limit=limit, offset=offset)
            if not page:
                break  # exit the loop if no more results
            results.extend(page)
            offset += limit
        df_ervisits = pd.DataFrame.from_records(results)

        data_path = "/opt/airflow/stash/raw_data_backups/data.csv"
        # os.makedirs(os.path.dirname(data_path), exist_ok=True)

        df_ervisits.to_csv(data_path, index=False)

    @task
    def transform():
        '''
            Transform the data from the CDC API to the format expected by acquisition task.
        '''
        geo_mapper = GeoMapper()
        df_ervisits = pd.read_csv("/opt/airflow/stash/raw_data_backups/data.csv")
        df_ervisits = df_ervisits.rename(columns={"week_end": "timestamp"})
        df_ervisits = df_ervisits.rename(columns=SIGNALS_MAP)

        df_ervisits = df_ervisits.astype(TYPE_DICT)

        # Format county fips to all be 5 digits with leading zeros
        df_ervisits["fips"] = df_ervisits["fips"].apply(lambda x: str(x).zfill(5) if str(x) != "0" else "0")

        keep_columns = ["timestamp", "geography", "county", "fips"]
        df_ervisits = df_ervisits[SIGNALS + keep_columns]

        for signal in SIGNALS:
            for geo in GEOS:
                df = df_ervisits.copy()
                df["val"] = df[signal]
                if geo == "nation":
                    df = df[df["geography"] == "United States"]
                    df["geo_id"] = "us"
                elif geo == "state":
                    df = df[(df["county"] == "All") & (df["geography"] != "United States")]
                    df["geo_id"] = df["geography"].apply(
                        lambda x: us.states.lookup(x).abbr.lower() if us.states.lookup(x) else "dc"
                    )
                elif geo == "hrr":
                    df = df[["fips", "val", "timestamp"]]
                    # fips -> hrr has a weighted version
                    df = geo_mapper.replace_geocode(df, "fips", "hrr")
                    df = df.rename(columns={"hrr": "geo_id"})
                elif geo == "msa":
                    df = df[["fips", "val", "timestamp"]]
                    # fips -> msa doesn't have a weighted version, so we need to add columns and sum ourselves
                    df = geo_mapper.add_population_column(df, geocode_type="fips", geocode_col="fips")
                    df = geo_mapper.add_geocode(df, "fips", "msa", from_col="fips", new_col="geo_id")
                    df = geo_mapper.aggregate_by_weighted_sum(df, "geo_id", "val", "timestamp", "population")
                    df = df.rename(columns={"weighted_val": "val"})
                elif geo == "hhs":
                    df = df[(df["county"] == "All") & (df["geography"] != "United States")]
                    df = df[["geography", "val", "timestamp"]]
                    df = geo_mapper.add_population_column(df, geocode_type="state_name", geocode_col="geography")
                    df = geo_mapper.add_geocode(df, "state_name", "state_code", from_col="state_name")
                    df = geo_mapper.add_geocode(df, "state_code", "hhs", from_col="state_code", new_col="geo_id")
                    df = geo_mapper.aggregate_by_weighted_sum(df, "geo_id", "val", "timestamp", "population")
                    df = df.rename(columns={"weighted_val": "val"})
                else:
                    df = df[df["county"] != "All"]
                    df["geo_id"] = df["fips"]
                # add se, sample_size, and na codes
                missing_cols = set(CSV_COLS) - set(df.columns)
                df = add_needed_columns(df, col_names=list(missing_cols))
                df_csv = df[CSV_COLS + ["timestamp"]]
                # actual export
                dates = create_export_csv(
                    df_csv,
                    geo_res=geo,
                    export_dir="/opt/airflow/stash/receiving",
                    sensor=signal,
                    weekly_dates=True,
                )


    @task
    def acquisition():
        '''
            Acquire the data from the transformed CSV files and insert into the database
        '''
        logger.info("Acquisition started")
        receiving = "/opt/airflow/stash/receiving"
        logger.info(os.listdir(receiving))
        for filename in os.listdir(receiving):
            if filename.endswith(".csv"):
                parts = filename.split('_')
                weekly = parts[0]
                time_value = parts[1]
                geo_type = parts[2]
                signal = '_'.join(parts[3:]).replace('.csv', '')

                # Read the CSV file into a DataFrame
                file_path = os.path.join(receiving, filename)
                df = pd.read_csv(file_path)

                df = df.where(pd.notnull(df), None)

                data = []
                # Prepare data for insertion
                for _, row in df.iterrows():
                    issue = datetime.datetime.now().strftime('%Y%m%d')
                    data.append((
                        row['geo_id'],
                        row['val'],
                        row['se'],
                        row['sample_size'],
                        row['missing_val'],
                        row['missing_se'],
                        row['missing_sample_size'],
                        time_value,
                        geo_type,
                        signal,
                        # issue
                    ))

                # Prepare the SQL insert query with placeholder
                insert_query = """
                    INSERT INTO epimetric_fake (
                        geo_id, val, se, sample_size, missing_val, missing_se, missing_sample_size, time_value, geo_type, signal
                    ) VALUES %s
                """

                # Log the insert query
                logging.info(insert_query)

                try:
                    # Use PostgresHook to execute the query
                    postgres_hook = PostgresHook(postgres_conn_id="tutorial_pg_conn")
                    conn = postgres_hook.get_conn()
                    cur = conn.cursor()
                    execute_values(cur, insert_query, data)
                    conn.commit()
                except Exception as e:
                    logging.error(f"Error inserting data: {e}")
                    return 1

    [create_nssp_table] >> pull() >> transform() >> acquisition()



dag = NSSP()