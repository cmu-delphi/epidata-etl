"""module for commonly used constants"""

from __future__ import annotations

import os
from pathlib import Path

from airflow.sdk import Param

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
# Manual smoke-test DAGs in dags/test/ are only registered outside production.
TEST_DAGS_ENABLED = RUNTIME_ENVIRONMENT in ("local", "development")
ASSET_SUFFIX = "raw_asset"

# DAG tags
TAG_ASSET_CONSUMER = "asset_consumer"
TAG_ASSET_GENERATOR = "asset_generator"
TAG_BACKFILL = "backfill"
TAG_REAL_INDICATOR = "indicator"
TAG_NOWCAST = "nowcast"
TAG_UNDER_CONSTRUCTION = "under_construction"
TAG_DEPRECATED = "deprecated"
TAG_UTILS = "utils"
TAG_SOCRATA = "socrata"

# DAG param keys shared across pipelines.
QUEUE_THROTTLE_ASSETS_PARAM_KEY = "queue_throttle_assets"
DELAY_ASSETS_PARAM_KEY = "delay_assets"
FORCE_DOWNLOAD_NEW_PARAM_KEY = "force_download_new"
DROP_TEMP_TABLES_PARAM_KEY = "drop_temp_tables"
MAX_CONCURRENT_PIPELINE_RUNS_KEY = "max_concurrent_pipeline_runs"
# Params specific to backfill asset DAGs (not pipeline DAGs).
BACKFILL_DAG_RUN_PARAMS = {
    "latest_file_per_date": Param(
        False,
        type="boolean",
        description=(
            "Load only the latest file per source date (per data type where a DAG has several) instead of "
            "every file, as the live pipeline would have. Trades fidelity for fewer runs."
        ),
    ),
    "patching": Param(
        False,
        type="boolean",
        description="Whether this backfill is for patching or not. Currently just a metadata flag with no other consequences.",
    ),
    QUEUE_THROTTLE_ASSETS_PARAM_KEY: Param(
        True,
        type="boolean",
        description=(
            "Backfill default override: emit each asset event only once the prior pipeline run has drained "
            "the run_queue. Set to False when running against a deployment that includes legacy Acquisition, "
            "which runs outside Airflow and adds wall-clock time that the queue cannot observe."
        ),
    ),
    DELAY_ASSETS_PARAM_KEY: Param(
        60 * 60,
        type="integer",
        description=(
            "Seconds to sleep between asset events, on top of the 5 s base delay. "
            "Only active when queue_throttle_assets=False (legacy-Acquisition fallback). "
            "Default of 1 hour covers most legacy Acquisition run times. "
            "Leave queue_throttle_assets=True unless the deployment includes legacy Acquisition running outside Airflow."
        ),
    ),
    "userid": Param(
        type="string",
        minLength=1,
        description="Backfill override: required, no default. Identifies the user who ran the backfill.",
    ),
    "emit_versioned_asset": Param(
        False,
        type="boolean",
        description="Backfill default override: suppress versioned_asset events so nowcast DAGs don't fire for every historical date. Use the nowcast_backfill DAG after loading data.",
    ),
    "emit_freshness_metric": Param(
        False,
        type="boolean",
        description="Backfill default override: suppress the Datadog data_freshness metrics, since historical files would report a large lag_days and trip freshness monitors.",
    ),
    "start_date": Param("0001-01-01", type="string", format="date"),
    "end_date": Param("9999-01-01", type="string", format="date"),
}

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
        description="You probably only need to touch this if you're running claims. Useful for debugging insertion operations. For each operation that happens on the table, this adds a brief comment on what operations have occured.",
    ),
    "finalize_indices": Param(
        default=True,
        type="boolean",
        description="Whether to rebuild PK/FK/indexes after the final asset event of this run. Set to False when "
        "this run is one part of a larger, segmented backfill, to avoid rebuilding indices after every part; "
        "rebuild manually (build_versioning_indices utility DAG) once the whole backfill is done.",
    ),
}

# Resolved at runtime by resolve_config_bundle (asset metadata → context params → default).
# These are the fallback default values. Backfill and other DAGs can override
# these as needed.
DEFAULT_VERSIONING_CONFIG_BUNDLE = {
    # Controls whether to create the versioning table with or without indices.
    # Backfill runs overwrite this to False for faster ingest.
    "init_versioning_with_indices": True,
    # Controls whether to create the versioning table with final PK/FK indices.
    # Backfill runs overwrite this to False to skip the time-consuming index
    # build, then set it to True on the final backfill event to build the
    # indices after all data is ingested.
    "finalize_versioning_with_indices": True,
    # Only Claims uses the non-default values of the parameters below.
    # Restricts versioning's previous-version scan to this many days before the
    # report date. -1 means scan all data.
    "time_window_days": -1,
    # The date column used by time_window_days to limit the versioning scan window.
    "time_window_column": "time_value",
    # When True, only the first data drop of each calendar month skips time
    # windowing (time_window_days=-1); subsequent drops in the same month use the
    # time_window_days window.
    "monthly_snapshots": False,
    # When False, the versioned_asset event is not emitted after versioning ingest.
    # Backfill runs set this to False to avoid triggering nowcast DAGs for every
    # historical date; use the nowcast_backfill DAG to run nowcasts after data is loaded.
    "emit_versioned_asset": True,
    # When False, versioning ingest does not report data_freshness metrics to Datadog.
    # Backfill runs set this to False so historical files do not report a large lag_days.
    "emit_freshness_metric": True,
}
VERSIONING_CONFIG = {name: p.value for name, p in VERSIONING_DAG_RUN_PARAMS.items()} | DEFAULT_VERSIONING_CONFIG_BUNDLE

# Operational control params surfaced on asset DAGs. DAGs that need them
# typically merge the whole bundle in via `params=... | DAG_CONTROL_PARAMS`.
DAG_CONTROL_PARAMS = {
    FORCE_DOWNLOAD_NEW_PARAM_KEY: Param(
        default=False,
        type="boolean",
        description="If true, forces re-download of source data, even if that data is already in the S3 bucket. Useful for manual dev runs.",
    ),
    DROP_TEMP_TABLES_PARAM_KEY: Param(
        default=os.getenv("CLEANUP_TEMP_TABLES", "true").lower() == "true",
        type="boolean",
        description="If true, drops temporary staging tables after the pipeline run completes.",
    ),
    QUEUE_THROTTLE_ASSETS_PARAM_KEY: Param(
        default=False,
        type="boolean",
        description=(
            "If True, the asset-emit task enqueues into run_queue and waits for capacity before emitting; "
            "the downstream pipeline's versioning step dequeues on completion. Off by default for normal "
            "scheduled runs (one-off events don't need throttling); turn on when triggering many DAGs at "
            "once and you want the queue to serialize parallelism. Backfill DAGs override this to True."
        ),
    ),
    MAX_CONCURRENT_PIPELINE_RUNS_KEY: Param(
        default=10,
        type="integer",
        description="Max downstream pipeline runs allowed in-flight before the next asset event is emitted. Only used when queue_throttle_assets is True.",
    ),
}

# Timestamps used in file path generation. They carry no tz information, but the
# convention is always UTC, so be explicit at the call site: pendulum.now(tz='UTC').
# TIMESTAMP_FORMAT and VERBOSE_TIMESTAMP_FORMAT are pendulum formats;
# VERBOSE_TIMESTAMP_DATETIME_FORMAT is the strftime equivalent of the latter, and
# TIMESTAMP_REGEX matches TIMESTAMP_FORMAT output.
TIMESTAMP_FORMAT = "YYYYMMDDTHHmmss"
VERBOSE_TIMESTAMP_FORMAT = "YYYY-MM-DDTHH:mm:ss"
VERBOSE_TIMESTAMP_DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
TIMESTAMP_REGEX = r"\d{4}\d{2}\d{2}T\d{2}\d{2}\d{2}"

# include/ ships in the image under AIRFLOW_HOME, but a deployed DAG bundle
# contains only dags/, so the path can't be derived from this file there.
# Without AIRFLOW_HOME (local Docker, scripts, tests) use the repo root.
_SQL_ROOT = Path(os.environ.get("AIRFLOW_HOME") or Path(__file__).resolve().parents[3])
BASE_SQL_PATH = str(_SQL_ROOT / "include" / "sql")

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"
SOCRATA_CONN_ID = "socrata_default"
GCP_CONN_ID = "gcp_conn_default"
GITHUB_API_BASE_URL = "https://api.github.com"
GITHUB_RAW_BASE_URL = "https://raw.githubusercontent.com"

# user agent for source that we need to scrape
DELPHI_URL = "https://delphi.cmu.edu/index.html"
USER_AGENT = f"Mozilla/5.0 (compatible; delphibot/1.0; +{DELPHI_URL})"

# used to throttle dags for versioning for both asset and pipeline dags
STALE_QUEUE_ENTRY_HOURS = 24

# Base delay before each asset event, to stop Airflow coalescing consecutive
# events into one DAG run. See https://github.com/apache/airflow/issues/54659.
ASSET_EVENT_BASE_DELAY_SECONDS = 5
