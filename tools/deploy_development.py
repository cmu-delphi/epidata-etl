"""deploy to development and run tests.

See local_run for a good example of what this does. It is primarily used in .github/workflows/deploy-development.yml via the various sub-commands. These are:

Options:
  --help  Show this message and exit.

Commands:
  check-for-previous-run-to-end  Check if there's an existing run and...
  get-dag-groups                 Classify indicator DAGs by execution...
  local-run                      Replicate the full CI deployment...
  start-single-asset-run         Create a backfill asset for a single DAG.
  start-single-pipeline-run      Create a backfill asset for a single DAG.
  start-single-backfill-run      Start a backfill run for a single DAG.
"""

# /usr/bin/env python3
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import click
import dags.common.core.constants as GLOBAL_CONST
import requests
from git import Repo
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# to understand this script, it is probably useful to reference the Airflow REST API documentation at https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html#operation/bulk_variables

BACKFILL_START_DATE = "2024-09-13T00:00:00Z"
BACKFILL_END_DATE = "2024-09-14T00:00:00Z"
GITHUB_ACTION = os.getenv("IN_GITHUB_ACTION", False)
DEPLOYMENT_URL = os.getenv("EPIDATA_ETL_DEVELOPMENT_DEPLOYMENT_URL", "localhost")
MAX_WAIT_START_TIME_MIN = 3
MAX_RUN_TIME_MIN = 10
PING_INTERVAL_SEC = 10
# How long to wait for the dag-processor to re-parse a DAG after a forced
# reparse before giving up and failing the trigger.
DAG_PARSE_TIMEOUT_SEC = 120
DAG_PARSE_POLL_INTERVAL_SEC = 5
PORT = os.getenv("AIRFLOW__API__PORT", "8080")
if PORT is not None and PORT != "":
    PORT = ":" + PORT
SCRIPT_START_TIME = datetime.now(tz=timezone(timedelta(0))).strftime(GLOBAL_CONST.VERBOSE_TIMESTAMP_DATETIME_FORMAT)
ASTRO_API_TOKEN = os.getenv("EPIDATA_ETL_DATA_OPS_WORKSPACE_AUTHOR_TOKEN", None)
PROJECT_PATH = Path(__file__).parent.parent


def _build_retrying_session() -> requests.Session:
    """A Session that retries transient failures against the Airflow/Astro API.

    Firing DAG-run triggers is CI's whole job now (deploy -> fire -> exit), so a
    network blip or a 5xx must not fail a deploy's triggers on the first attempt.
    POST is added to allowed_methods (urllib3 omits it by default) because the
    trigger is a POST; a retry reuses the same request body, so logical_date
    stays fixed and a retry after a lost response can only 409, never
    double-trigger. Connection errors retry automatically.
    """
    retry = Retry(
        total=5,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "POST", "PUT"}),
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


SESSION = _build_retrying_session()
# switch the context based on the deployment url
if ASTRO_API_TOKEN is None:
    # if this is local, we need to make our own token
    auth_response = SESSION.post(
        f"http://{DEPLOYMENT_URL}{PORT}/auth/token",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        # these are the default for local deployments
        data={"username": "admin", "password": "admin"},
    )
    ASTRO_API_TOKEN = auth_response.json().get("access_token")
    http = "http"
else:
    http = "https"
DEFAULT_HEADERS = {"Accept": "application/json", "Authorization": f"Bearer {ASTRO_API_TOKEN}"}


@click.group()
def cli():
    """Various utilities to run indicator DAGs which have changed in the most recent commit. See local-run for local usage, or .github/workflows/deploy-development.yml for it's use in CI/CD."""
    pass


def to_datetime(timestamp: str) -> datetime:
    """Convert a timestamp string to a datetime object with UTC timezone."""
    return datetime.strptime(timestamp, GLOBAL_CONST.VERBOSE_TIMESTAMP_DATETIME_FORMAT).replace(
        tzinfo=timezone(timedelta(0))
    )


def from_datetime(timestamp: datetime) -> str:
    """Convert a datetime object to a formatted timestamp string."""
    return timestamp.strftime(GLOBAL_CONST.VERBOSE_TIMESTAMP_DATETIME_FORMAT)


def _parse_api_datetime(timestamp: str) -> datetime:
    """Parse an Airflow REST API ISO-8601 timestamp into an aware datetime.

    The API returns values like ``2024-01-01T12:00:00.123456Z``; fromisoformat
    accepts the offset form, so we normalize a trailing ``Z`` to ``+00:00``.
    """
    return datetime.fromisoformat(timestamp.replace("Z", "+00:00"))


def str_to_date(timestamp: str) -> str:
    """Takes an Airflow timestamp string and extracts just the date portion
    in YYYY-MM-DD format.
    >>> str_to_date("2024-01-01T12:00:00Z")
    '2024-01-01'
    """
    return to_datetime(timestamp[:-1]).strftime("%Y-%m-%d")


def get_updated_directories() -> set:
    """Get directories containing files that have changed in the last commit."""
    repo = Repo(PROJECT_PATH)
    assert not repo.bare
    click.echo(f"HEAD: {repo.head.commit.hexsha}")
    click.echo(f"HEAD~1: {repo.head.commit.parents[0].hexsha}")
    files_changed = repo.git.diff("HEAD~1..HEAD", name_only=True).split("\n")
    updated_directories = set()
    for filename in files_changed:
        if "dags" in Path(filename).parts:
            updated_directories.add(Path(filename))
    return updated_directories


def generate_dag_mapping():
    """
    Fetches all assets from the Airflow API and generates a mapping of
    data source names to asset DAGs.

    Derives the data source key from each asset's alias (if present) or its
    name, by stripping the ``_{ASSET_SUFFIX}`` suffix. Aliases take precedence
    and are used when the DAG ID doesn't follow the ``{PIPELINE_ID}_{ASSET_SUFFIX}``
    format, but may not be present as they are generated at DAG run time.

    Returns:
        defaultdict(list): ``{data_source_name: [dag_id, ...]}``

    Raises:
        requests.HTTPError: If the API request fails.

    Note:
        While data source names match their corresponding pipeline DAG IDs,
        keys are not validated — mapped DAGs may be under construction
        or not yet implemented. Refer to :func:`get_current_pipeline_dags`
    """
    dag_mapping = defaultdict(list)
    response = SESSION.get(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/assets",
        headers=DEFAULT_HEADERS,
    )
    response.raise_for_status()
    data = response.json()

    for asset in data["assets"]:
        # Note: aliases are generated at dag run time and may not show up
        # used when the dag id doesn't follow expected format of ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
        aliases = asset["aliases"]
        if len(aliases) > 0:
            data_souce = aliases[0]["name"].split(f"_{GLOBAL_CONST.ASSET_SUFFIX}")[0]
        else:
            data_souce = asset["name"].split(f"_{GLOBAL_CONST.ASSET_SUFFIX}")[0]
        produce_tasks = asset["producing_tasks"]
        asset_dags = [task["dag_id"] for task in produce_tasks if "backfill" not in task["dag_id"]]
        dag_mapping[data_souce].extend(asset_dags)
    return dag_mapping


def get_current_pipeline_dags():
    """
    Fetches all active pipeline DAGs from the Airflow API, filtered by the
    asset consumer tag and excluding any DAGs tagged as under construction.
    """
    response = SESSION.get(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags?tags={GLOBAL_CONST.TAG_ASSET_CONSUMER}",
        headers=DEFAULT_HEADERS,
    )
    response.raise_for_status()
    current_dags = []
    for entry in response.json()["dags"]:
        tags = [tag_entry["name"] for tag_entry in entry["tags"]]
        if GLOBAL_CONST.TAG_UNDER_CONSTRUCTION in tags:
            continue
        else:
            current_dags.append(entry["dag_id"])
    return current_dags


def classify_dags(
    updated_directories: set,
    dag_mapping: defaultdict,
    run_all: bool,
    verbose: bool,
) -> tuple[list, list, list]:
    """Determine whether and/or how each DAG needs to run based on changes and tags.

    Classification Rules:
    - A DAG is watched if:
      1. It isn't tagged as under construction or deprecated
      2. Either its immediate parent folder is in `updated_directories`, or `common/core` has updated
    - A DAG is classified as:
      - backfill asset: tagged as asset generator AND backfill
      - regular asset: tagged as asset generator, NOT backfill
      - consume asset: tagged as asset consumer

    Parameters
    ----------
    updated_directories : set
        Directories which contain files that have changed.
    run_all : bool
        Should we run all indicators regardless of `updated_directories`?
        Automatically set to True if common/core has changed.
    verbose : bool
        Enable verbose logging output.

    Returns
    -------
    tuple[list, list, list]
        - dags_to_run_backfill_asset: DAG IDs for asset backfill
        - dags_to_run_regular_asset: DAG IDs for regular asset generation
        - dags_to_run_consume_asset: DAG IDs for asset consumers
    """
    dags_to_run_backfill_asset = set()
    dags_to_run_regular_asset = set()
    dags_to_run_consume_asset = set()

    run_all_asset = False
    run_all_pipeline = False

    for d in updated_directories:
        parent_path_str = str(d.parent)
        if "dags/common/core" in parent_path_str:
            run_all = True
            break
        if "dags/common/asset" in parent_path_str:
            run_all_asset = True
            continue
        if "dags/common/pipeline" in parent_path_str:
            run_all_pipeline = True
            continue
        if run_all_asset and run_all_pipeline:
            run_all = True
            break

        # ignore non indicator dags
        if "delphi_" not in str(d):
            continue
        data_source = d.parts[1].split("delphi_")[1]

        # utils either are task files that's scattered between asset and pipeline or constants
        # easier to test all instead having to read/analyze task files
        if "utils" in d.parts[2]:
            dags_to_run_backfill_asset.add(f"{data_source}_backfill_asset")
            dags_to_run_regular_asset.update(dag_mapping[data_source])
            dags_to_run_consume_asset.add(data_source)

        if "backfill_asset" in d.name:
            dags_to_run_backfill_asset.add(f"{data_source}_backfill_asset")
        elif "asset" in d.name:
            dags_to_run_regular_asset.update(dag_mapping[data_source])
        elif "pipeline" in d.name:
            dags_to_run_consume_asset.add(data_source)

    if verbose:
        click.echo(f"Running everything? {run_all}")
        if not run_all:
            click.echo(f"Running every asset dag? {run_all_asset}")
            click.echo(f"Running every pipeline dag? {run_all_pipeline}")

    if run_all or run_all_asset or run_all_pipeline:
        all_assets = [dag for dags in dag_mapping.values() for dag in dags if "asset_ingestion" in dag]
        all_pipeline = get_current_pipeline_dags()
        if run_all:
            dags_to_run_regular_asset = all_assets
            dags_to_run_consume_asset = all_pipeline
        if run_all_asset:
            dags_to_run_regular_asset = all_assets
        if run_all_pipeline:
            dags_to_run_consume_asset = all_pipeline

    dags_to_run_backfill_asset = list(dags_to_run_backfill_asset)
    dags_to_run_regular_asset = list(dags_to_run_regular_asset)
    dags_to_run_consume_asset = list(dags_to_run_consume_asset)
    dags_to_watch = dags_to_run_backfill_asset + dags_to_run_regular_asset + dags_to_run_consume_asset

    if verbose:
        click.echo(f"dags_to_run_asset_backfill={dags_to_run_backfill_asset}")
        click.echo(f"dags_to_run_regular_asset={dags_to_run_regular_asset}")
        click.echo(f"dags_to_run_consume_asset={dags_to_run_consume_asset}")
        click.echo(f"dags_to_watch={dags_to_watch}")

    if GITHUB_ACTION:
        github_output = os.environ.get("GITHUB_OUTPUT")
        if not github_output:
            raise ValueError("GITHUB_OUTPUT not defined when `GITHUB_ACTION` is true.")
        with open(github_output, "a") as f:
            f.write(f"dags_to_run_asset_backfill={dags_to_run_backfill_asset}\n")
            f.write(f"dags_to_run_asset_generate={dags_to_run_regular_asset}\n")
            f.write(f"dags_to_run_asset_consume={dags_to_run_consume_asset}\n")
            f.write(f"dags_to_watch={dags_to_watch}\n")

    return dags_to_run_backfill_asset, dags_to_run_regular_asset, dags_to_run_consume_asset


def _start_single_run(dag_id: str, conf):
    """Create a backfill asset for the specified DAG.

    Internal function that creates a manual DAG run with configuration for
    asset-based backfills. This is used for DAGs that generate assets and
    need special backfill handling.
    """
    # Block until the dag-processor has re-parsed the freshly deployed code, so
    # we never trigger a run against a stale DAG version.
    wait_for_dag_parsed(dag_id)

    repo = Repo(PROJECT_PATH)
    commit_link = f"https://github.com/cmu-delphi/epidata-etl/commit/{repo.head.commit.hexsha}"
    dag_type = "asset" if conf["force_download_new"] else "pipeline"
    response = SESSION.post(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}/dagRuns",
        headers=DEFAULT_HEADERS,
        json={
            "logical_date": datetime.now(tz=timezone(timedelta(0))).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "conf": conf,
            "note": f"{dag_type} run by CD/CI: {commit_link}",
        },
    )
    # A 409 means a run already exists for this logical_date. Since SESSION
    # retries reuse the same body (same logical_date), this is what a retry sees
    # after the first attempt actually reached the server but its response was
    # lost — the trigger already happened, so treat it as success rather than
    # double-triggering or failing the deploy.
    if response.status_code == 409:
        click.echo(f"{dag_id} already triggered for this logical_date (idempotent retry); skipping")
        return None
    response.raise_for_status()
    msg = f"triggering {dag_id} dag with force download set to {conf['force_download_new']}"
    click.echo(msg)

    return response.json()


@cli.command()
@click.argument("dag_id")
def start_single_asset_run(dag_id: str):
    """Create asset  for a single DAG.

    Internal function that creates a manual DAG run with configuration for
    asset-based backfills. This is used for DAGs that generate assets and
    need special backfill handling.
    """
    return _start_single_asset_run(dag_id)


def _start_single_asset_run(dag_id: str):
    conf = {
        GLOBAL_CONST.FORCE_DOWNLOAD_NEW_PARAM_KEY: True,
        GLOBAL_CONST.QUEUE_THROTTLE_ASSETS_PARAM_KEY: True,
        GLOBAL_CONST.DROP_TEMP_TABLES_PARAM_KEY: True,
    }
    return _start_single_run(dag_id, conf)


@cli.command()
@click.argument("dag_id")
def start_single_pipeline_run(dag_id: str):
    """Create asset for a single DAG.

    Internal function that creates a manual DAG run with configuration for
    asset-based backfills. This is used for DAGs that generate assets and
    need special backfill handling.
    """
    return _start_single_pipeline_run(dag_id)


def _start_single_pipeline_run(dag_id: str):
    conf = {
        GLOBAL_CONST.FORCE_DOWNLOAD_NEW_PARAM_KEY: False,
        GLOBAL_CONST.QUEUE_THROTTLE_ASSETS_PARAM_KEY: True,
        GLOBAL_CONST.DROP_TEMP_TABLES_PARAM_KEY: True,
    }
    current_pipeline_dag = get_current_pipeline_dags()
    if dag_id in current_pipeline_dag:
        # the proper way to trigger pipeline dag is to through the asset dag, but skip the download
        dag_mapping = generate_dag_mapping()
        associated_asset_dags = dag_mapping.get(dag_id)
        if associated_asset_dags:
            # shouldn't matter which source, we're checking pipeline behavior
            return _start_single_run(associated_asset_dags[0], conf)


@cli.command()
@click.argument("dag_id")
def start_single_backfill_asset_run(dag_id: str):
    """Create asset  for a single DAG.

    Internal function that creates a manual DAG run with configuration for
    asset-based backfills. This is used for DAGs that generate assets and
    need special backfill handling.
    """
    return _start_single_backfill_asset_run(dag_id)


def _start_single_backfill_asset_run(dag_id: str):
    """Create asset  for a single DAG."""
    conf = {
        "start_date": str_to_date(BACKFILL_START_DATE),
        "end_date": str_to_date(BACKFILL_END_DATE),
    }
    return _start_single_run(dag_id, conf)


@cli.command()
@click.argument("dag_id")
@click.option(
    "--ran-after",
    default=SCRIPT_START_TIME,
    help="A datetime with the format YYYY-MM-DDTHH:MM:SS, giving the time after which jobs should be considered running, and we should wait for them to finish.",
)
def check_for_previous_run_to_end(
    dag_id: str,
    ran_after: str,
    verbose: bool = False,
) -> None:
    """Check if there's an existing run and error out if found.

    Prevents concurrent execution of the same DAG type by checking if there's
    already a running instance of the specified DAG run type. This ensures
    that we don't have conflicting runs that could interfere with each other.
    """
    _check_for_previous_run_to_end(dag_id, ran_after, verbose)


def _check_for_previous_run_to_end(
    dag_id: str,
    ran_after: str,
    verbose: bool = False,
) -> None:
    """Check if there's an existing run and error out if found.

    Prevents concurrent execution of the same DAG type by checking if there's
    already a running instance of the specified DAG run type. This ensures
    that we don't have conflicting runs that could interfere with each other.

    Parameters
    ----------
    see get_relevant_run

    Notes
    -----
    This is a safety mechanism to prevent race conditions and ensure that
    only one deployment operation runs at a time for each DAG.
    """
    existing_run = get_relevant_run(dag_id, ran_after)
    if existing_run is None:
        if verbose:
            click.echo(f"no previous job for {dag_id}")
        return
    else:
        ValueError("Existing Dag run started since this script started. Re-run after it has completed.")


def get_relevant_run(
    dag_id: str,
    ran_after: str,
) -> dict | None:
    """Get the most recent run of a specific type for a DAG.

    We don't have a great way of getting a stable handle to the DAG runs we need
    to watch; the standard backfill triggered runs don't give enough detail in
    `Get Backfill`, while the asset triggered runs don't give a way to get
    events associated with assets. To get around this, we look for runs that
    have occured since the given time. It it thus important to not schedule runs
    of that type while one is already occuring!

    Parameters
    ----------
    dag_id : str
        The ID of the DAG to query
    ran_after : str
        Timestamp string - only consider runs that started after this time

    Returns
    -------
    dict | None
        The DAG run information if found, None if no matching run exists
    """
    all_runs = SESSION.get(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}/dagRuns",
        headers=DEFAULT_HEADERS,
        params={"order_by": ["-run_after"], "limit": 3},
    )
    all_runs.raise_for_status()
    # convert to a datetime
    ran_after_dt = to_datetime(ran_after)
    for given_run in all_runs.json()["dag_runs"]:
        # getting the queued time in the right timezone is surprisingly complicated
        queued_at = to_datetime(given_run["queued_at"][:-8])
        # we assume that only one run is relevant

        if queued_at >= ran_after_dt:
            return given_run
    # it may have simply not started yet, in which case return a None
    return None


def get_dag_details(dag_id: str) -> dict:
    """Fetch the Airflow DAG details object (file_token, last_parsed_time, ...)."""
    response = SESSION.get(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}",
        headers=DEFAULT_HEADERS,
    )
    response.raise_for_status()
    return response.json()


def reparse_dag(dag_id: str) -> None:
    """Ask Airflow to reparse a DAG file so the latest deployed code is used.

    Requests a reparse of the given DAG's file. Note this only *queues* the
    reparse; it does not wait for it to finish. Use wait_for_dag_parsed if you
    need to block until the new code is actually loaded.
    """
    file_token = get_dag_details(dag_id)["file_token"]
    if file_token is None or file_token == "null":
        raise ValueError(f"file_token has no value for {dag_id}")

    reparse_response = SESSION.put(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/parseDagFile/{file_token}",
        headers=DEFAULT_HEADERS | {"Cache-Control": "no-cache"},
    )
    # The reparse request is keyed by file (PK = md5(bundle_name:relative_fileloc)),
    # so a 409 means a parse for this file is already pending — which is exactly
    # the state we want before polling. This happens on a SESSION retry after a
    # lost response, or when another DAG in the same file is reparsed in parallel.
    # Treat it as success rather than failing the trigger.
    if reparse_response.status_code == 409:
        return
    reparse_response.raise_for_status()


def wait_for_dag_parsed(
    dag_id: str,
    timeout_sec: int = DAG_PARSE_TIMEOUT_SEC,
    interval_sec: int = DAG_PARSE_POLL_INTERVAL_SEC,
    verbose: bool = True,
) -> None:
    """Force a reparse and block until Airflow confirms the DAG was re-parsed.

    Astro's deploy completes before this trigger job starts, so the new code is
    already on the deployment — but the dag-processor may not have re-serialized
    it yet. Triggering a run before then would launch stale code. We request a
    reparse and poll last_parsed_time until it advances past the value seen
    before the request. Comparing against the prior value (rather than wall-clock
    "now") sidesteps clock skew between the CI runner and the Airflow server.
    """
    previous = get_dag_details(dag_id).get("last_parsed_time")
    previous_dt = _parse_api_datetime(previous) if previous else None

    reparse_dag(dag_id)

    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        current = get_dag_details(dag_id).get("last_parsed_time")
        current_dt = _parse_api_datetime(current) if current else None
        # A brand-new DAG has no prior parse, so any parse counts; otherwise we
        # need the timestamp to have moved forward past our reparse request.
        if current_dt is not None and (previous_dt is None or current_dt > previous_dt):
            if verbose:
                click.echo(f"{dag_id} re-parsed at {current}")
            return
        time.sleep(interval_sec)

    raise TimeoutError(f"timed out after {timeout_sec}s waiting for {dag_id} to be re-parsed")


# utilities defined, now we get into what is actually run from the cli
@cli.command()
@click.option(
    "--all",
    "run_all",
    is_flag=True,
    help="Should we run all indicators, regardless of whether they have changed or not?",
)
@click.option("--verbose", is_flag=True, help="print messages")
def get_dag_groups(run_all: bool, verbose: bool):
    """Classify indicator DAGs by execution requirements."""
    dag_mapping = generate_dag_mapping()
    _get_dag_groups(run_all, dag_mapping, verbose)


def _get_dag_groups(run_all: bool, dag_mapping: defaultdict, verbose: bool):
    """Internal function to classify DAGs by execution requirements.

    Check git changes and DAG tags to determine which DAGs need to be
    executed and categorizes them into appropriate execution groups.

    Parameters
    ----------
    run_all : bool
        Force execution of all indicator DAGs regardless of changes
    verbose : bool
        Enable detailed output of the classification process

    Returns
    -------
    tuple
        A tuple containing three lists:
        - dags_to_run_backfill_asset: DAGs requiring backfill assets
        - dags_to_run_regular_asset: DAGs requiring regular (force download) asset
        - dags_to_run_consume_asset: DAGs requiring pipeline (asset consumer)

    """
    # 1. get the folders where files have changed
    unique_directories = get_updated_directories()
    # 2. use tags to classify whether it depends/creates assets and those which
    # don't
    dags_to_run_backfill_asset, dags_to_run_regular_asset, dags_to_run_consume_asset = classify_dags(
        unique_directories, dag_mapping, run_all=run_all, verbose=verbose
    )
    return dags_to_run_backfill_asset, dags_to_run_regular_asset, dags_to_run_consume_asset


@cli.command()
@click.option("--all", "run_all", is_flag=True, help="run all indicators, regardless of whether they have updated")
@click.option("--verbose", is_flag=True, help="print messages")
def local_run(run_all: bool, verbose: bool) -> None:
    """Replicate the full CI deployment behavior locally.

    CLI command that executes the complete deployment workflow locally,
    including DAG classification, setup, execution, and monitoring. This is
    useful for testing deployment changes before merging them. Note that your S3
    bucket/minio needs data for the default Schedule assigned in the DAG
    (typically defaults to "2024-09-13T12:00:00" because that a file like this
    exists for NSSP).

    Parameters
    ----------
    run_all : bool
        Run all indicator DAGs regardless of changes
    verbose : bool
        Enable detailed output throughout the process
    """
    if verbose:
        click.echo(f"starting at {SCRIPT_START_TIME}")
    ran_after = SCRIPT_START_TIME

    click.echo("finding the updated directories")
    # 1. get the folders where files have changed
    # 2. use tags to classify whether it depends/creates assets and those which
    # don't
    dag_mapping = generate_dag_mapping()

    dags_to_run_backfill_asset, dags_to_run_regular_asset, dags_to_run_consume_asset = _get_dag_groups(
        run_all, dag_mapping, verbose
    )
    click.echo(f"running a backfill asset on {dags_to_run_backfill_asset}")
    click.echo(f"running a regular asset on {dags_to_run_regular_asset}")
    click.echo(f"running a pipeline on {dags_to_run_consume_asset}")

    watch_dags = dags_to_run_backfill_asset + dags_to_run_regular_asset + dags_to_run_consume_asset
    # 3. reparse to make sure the latest code is actually being used
    # all of them need to be reparsed
    for dag_id in watch_dags:
        _check_for_previous_run_to_end(dag_id, ran_after=ran_after, verbose=verbose)

    # 4. actually start them running
    for dag_id in dags_to_run_backfill_asset:
        click.echo(f"triggering backfill dag on {dag_id} on {BACKFILL_START_DATE} to {BACKFILL_END_DATE}")
        _start_single_backfill_asset_run(dag_id)

    for dag_id in dags_to_run_regular_asset:
        _start_single_asset_run(dag_id)

    # TODO figure out a way to trigger asset dags only
    # meanwhile filter out pipeline dags that's already in dags_to_run_regular_asset
    for dag_id in dags_to_run_consume_asset:
        associated_asset_dags = dag_mapping[dag_id]
        if any(dag in dags_to_run_regular_asset for dag in associated_asset_dags):
            click.echo(f"{dag_id} already triggered by {associated_asset_dags}")
            continue
        else:
            _start_single_pipeline_run(dag_id)


if __name__ == "__main__":
    cli()
