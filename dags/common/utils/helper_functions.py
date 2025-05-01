"""module for commonly used functions"""

import numpy as np
import pandas as pd
from airflow.providers.amazon.aws.hooks.s3 import S3Hook


def determine_pull_source(source, key_prefix, bucket, **context) -> str:
    """Determine pulling source data from api or file stash.

    Parameters
    ----------
    source: name of data being pulled (may be the source name or dataset type)
    key_prefix: start of the parquet file stored in s3 (without the execution date)
    bucket: bucket name

    """
    s3_hook = S3Hook(aws_conn_id="aws_default")
    key = f"{key_prefix}_{context['ds_nodash']}.parquet"
    dag_run = context["dag_run"]
    run_type = dag_run.run_type
    try:
        good_key = s3_hook.head_object(key=key, bucket_name=bucket)
    except Exception:
        good_key = None

    if run_type == "backfill":
        # Pull from file if possible, else stop backfill for that nwss type
        return f"pull_{source}_from_file" if good_key else None
    else:
        # Pull from file if possible, else pull from API
        return f"pull_{source}_from_file" if good_key else f"pull_{source}_from_api"


# TODO remove column rename for process_data since we want to keep the original column names in the db
def process_data(df, column_dict=None, column_rename=None) -> pd.DataFrame:
    if not column_dict:
        return df
    else:
        if column_rename:
            df.rename(columns=column_rename, inplace=True)
        df = df[list(column_dict.keys())]
        df = df.astype(column_dict)
        df = df.replace(np.nan, None)
        return df
