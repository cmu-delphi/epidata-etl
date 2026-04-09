"""module for commonly used constants"""

from __future__ import annotations

import os

from airflow.sdk import Param

# useful tags
TAG_ASSET_CONSUMER = "asset_consumer"
TAG_ASSET_GENERATOR = "asset_generator"
TAG_BACKFILL = "backfill"
TAG_REAL_INDICATOR = "indicator"
TAG_UNDER_CONSTRUCTION = "under_construction"
TAG_DEPRECATED = "deprecated"
TAG_UTILS = "utils"
TAG_SOCRATA = "socrata"

# Metadata parameters for a given DAG run.
VERSIONING_DAG_RUN_PARAMS = {
    "userid": Param(
        default="root",
        type="string",
        description="A free-form field for identifying the user who ran the pipeline.",
    ),
    "version_history_comment": Param(
        default="",
        type=["null", "string"],
        description="A free-form metadata comment about the pipeline run.",
    ),
    "add_versioning_debug_comments": Param(
        default=False,
        type="boolean",
        description="Useful for debugging insertion operations. For each operation that happens on the table, this adds a brief comment on what operations have occured.",
    ),
}

FORCE_DOWNLOAD_PARAM = {
    "force_download_new": Param(
        default=False,
        type="boolean",
        description="If true, forces re-download of source data, even if that data is already in the S3 bucket. Useful for manual dev runs.",
    ),
}

SKIP_ACQ_PARAM = {
    "skip_acquisition": Param(
        default=False,
        type="boolean",
        description="If true, skips acquisition operations.",
    )
}

# Timestamp used in file path generation. Note that these contain no tz information, but our
# convention is to always use UTC. Make sure to be explicit i.e. pendulum.now(tz='UTC')
# datetime format string (likely unused, here for reference)
# TIMESTAMP_FORMAT = "%Y%m%dT%H%M%s"
# pendulum format string
TIMESTAMP_FORMAT = "YYYYMMDDTHHmmss"
VERBOSE_TIMESTAMP_FORMAT = "YYYY-MM-DDTHH:mm:ss"
VERBOSE_TIMESTAMP_DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
TIMESTAMP_REGEX = r"\d{4}\d{2}\d{2}T\d{2}\d{2}\d{2}"

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"
SOCRATA_CONN_ID = "socrata_conn_id"
GCP_CONN_ID = "gcp_conn_default"
CRONICLE_CONN_ID = "cronicle_default"
ACQUISITION_CONN_ID = "acquisition_ssh_default"
GITHUB_API_CONN_ID = "github_api_default"
GITHUB_DATA_CONN_ID = "github_raw_content_default"

# user agent for source that we need to scrape
DELPHI_URL = "https://delphi.cmu.edu/index.html"
USER_AGENT = f"Mozilla/5.0 (compatible; delphibot/1.0; +{DELPHI_URL})"
