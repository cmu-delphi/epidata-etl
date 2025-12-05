"""deploy to development and run tests.

See local_run for a good example of what this does. It is primarily used in .github/workflows/deploy-development.yml via the various sub-commands. These are:

Options:
  --help  Show this message and exit.

Commands:
  get-dag-groups             Classify indicator DAGs by execution...
  local-run                  Replicate the full CI deployment behavior...
  setup-dag                  Prepare a DAG for execution by parsing and...
  start-single-asset-run     Create a backfill asset for a single DAG.
  start-single-backfill-run  Start a backfill run for a single DAG.
  watch-run                  Monitor a DAG run until completion or timeout.
"""

# /usr/bin/env python3
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Literal

import click
import dags.common.utils.constants as GLOBAL_CONST
import requests
from git import Repo

# to understand this script, it is probably useful to reference the Airflow REST API documentation at https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html#operation/bulk_variables

BACKFILL_START_DATE = "2024-09-13T00:00:00Z"
BACKFILL_END_DATE = "2024-09-14T00:00:00Z"
GITHUB_ACTION = os.getenv("IN_GITHUB_ACTION", False)
DEPLOYMENT_URL = os.getenv("EPIDATA_ETL_DEVELOPMENT_DEPLOYMENT_URL", "localhost")
MAX_RUN_TIME_MIN = 25
PING_INTERVAL_SEC = 10
PORT = os.getenv("AIRFLOW__API__PORT", "8080")
if PORT is not None and PORT != "":
    PORT = ":" + PORT
SCRIPT_START_TIME = datetime.now(tz=timezone(timedelta(0))).strftime(GLOBAL_CONST.VERBOSE_TIMESTAMP_DATETIME_FORMAT)
ASTRO_API_TOKEN = os.getenv("EPIDATA_ETL_DATA_OPS_WORKSPACE_AUTHOR_TOKEN", None)
# switch the context based on the deployment url
if ASTRO_API_TOKEN is None:
    # if this is local, we need to make our own token
    auth_response = requests.post(
        f"http://{DEPLOYMENT_URL}{PORT}/auth/token",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        # these are the default for local deployments
        data={"username": "admin", "password": "admin"},
    )
    ASTRO_API_TOKEN = auth_response.json().get("access_token")
    http = "http"
    # no need to wait for files to upload if we're on localhost
    FILE_UPLOAD_DELAY_SEC = 0
else:
    http = "https"
    FILE_UPLOAD_DELAY_SEC = 60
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


def str_to_date(timestamp: str) -> str:
    """Takes an Airflow timestamp string and extracts just the date portion
    in YYYY-MM-DD format.
    >>> str_to_date("2024-01-01T12:00:00Z")
    '2024-01-01'
    """
    return to_datetime(timestamp[:-1]).strftime("%Y-%m-%d")


def get_updated_directories(source=".") -> set:
    """Get directories containing files that have changed in the last commit."""
    repo = Repo(source)
    assert not repo.bare
    files_changed = repo.git.diff("HEAD~1..HEAD", name_only=True).split("\n")

    return set([os.path.dirname(filename) for filename in files_changed])


def classify_dags(updated_directories: set, run_all: bool, verbose):
    """Determine whether and/or how each DAG needs to run based on changes and tags.

    This function implements the core logic for determining which DAGs need to be
    executed and how they should be run. It analyzes DAG tags and directory changes
    to classify DAGs into different execution categories.

    Classification Rules:
    - A DAG is watched if:
      1. It isn't tagged as under construction or deprecated
      2. Either its immediate parent folder is in `updated_directories`, or `common` has updated
    - A DAG is run using asset backfill if:
      1. It is watched AND
      2. It is tagged as an asset generator AND
      3. It is tagged as a backfill DAG
    - A DAG is run using standard backfill if:
      1. It is watched AND
      2. It is not tagged as either an asset generator or an asset consumer

    Parameters
    ----------
    updated_directories : set
        Directories which contain files that have changed. Ideally any DAG which has
        updated or had dependencies which updated should be included.
    run_all : bool
        Should we run all indicators regardless of what's in `updated_directories`?
        This is automatically set to True if common utilities have changed.
    verbose : bool, optional
        Enable verbose logging output, by default False

    Returns
    -------
    tuple
        A tuple containing three lists:
        - dags_to_run_standard_backfill: List of DAG IDs for standard backfill
        - dags_to_run_backfill_asset: List of DAG IDs for asset backfill
        - dags_to_watch: List of DAG IDs to monitor for completion

    Notes
    -----
    If the common utilities directory has been updated, all indicator DAGs will be
    marked for execution regardless of individual file changes, as code inspection
    for dependency tracking is complex and error-prone.
    """
    # if the common utils have updated, we're rerunning all indicators, b/c code
    # inspection is a can of worms
    for directory in updated_directories:
        dir_in_common = re.search("dags/common", directory)
        if dir_in_common is not None:
            run_all = True
            break
    if verbose:
        click.echo(f"Running everything? {run_all}")
    dags_response = requests.get(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags",
        headers=DEFAULT_HEADERS,
    )
    dags_response.raise_for_status()
    dag_list = dags_response.json()["dags"]
    updated_dags = []
    dags_to_run_asset_backfill = []
    dags_to_run_standard_backfill = []
    dags_to_watch = []
    # go through the dags and see if anything in their folder has updated
    for dag in dag_list:
        # dag["tags"] is a list of dictionaries with dag names in it as well, for
        # whatever reason; drop those and just get a list of the tags
        dag["tag_names"] = [dag_tag["name"] for dag_tag in dag["tags"]]

        # we don't actually want to run development tests on deprecated or known faulty DAGs, so pass over them
        if GLOBAL_CONST.TAG_DEPRECATED in dag["tag_names"] or GLOBAL_CONST.TAG_UNDER_CONSTRUCTION in dag["tag_names"]:
            continue

        # TODO this match isn't quite right; what if the utils in a subdirectory change w/out the main files changing?
        dag["source_directory"] = os.path.dirname(dag["relative_fileloc"])
        if run_all:
            # if common has updated, we should run all of the indicators
            dag["updated"] = GLOBAL_CONST.TAG_REAL_INDICATOR in dag["tag_names"]
        else:
            for unique_dir in updated_directories:
                dag["updated"] = re.search(dag["source_directory"], unique_dir) is not None
                if dag["updated"]:
                    updated_dags.append(dag)
                    break
        if dag["updated"]:
            if GLOBAL_CONST.TAG_ASSET_GENERATOR in dag["tag_names"]:
                if GLOBAL_CONST.TAG_BACKFILL in dag["tag_names"]:
                    # run and watch these; they use a stand-alone dag to do backfill
                    dags_to_run_asset_backfill.append(dag["dag_id"])
                    dags_to_watch.append(dag["dag_id"])
                else:
                    # we're ignoring the non-backfill assets for now
                    pass
            elif GLOBAL_CONST.TAG_ASSET_CONSUMER in dag["tag_names"]:
                # only watch, the asset will handle triggering it
                dags_to_watch.append(dag["dag_id"])
            else:
                # the remaining dags are just your standard dags that use standard
                # backfill procedures
                dags_to_run_standard_backfill.append(dag["dag_id"])
                dags_to_watch.append(dag["dag_id"])
    if verbose:
        click.echo(f"dags_to_run_standard_backfill={dags_to_run_standard_backfill}")
        click.echo(f"dags_to_run_asset_backfill={dags_to_run_asset_backfill}")
        click.echo(f"dags_to_watch={dags_to_watch}")
    if GITHUB_ACTION:
        github_output = os.environ.get("GITHUB_OUTPUT")
        if not github_output:
            raise ValueError("github_output not defined when `GITHUB_ACTION` is true.")
        with open(github_output, "a") as f:
            f.write(f"dags_to_run_standard_backfill={dags_to_run_standard_backfill}\n")
            f.write(f"dags_to_run_asset_backfill={dags_to_run_asset_backfill}\n")
            f.write(f"dags_to_watch={dags_to_watch}\n")

    return dags_to_run_standard_backfill, dags_to_run_asset_backfill, dags_to_watch


@cli.command()
@click.argument("dag_id")
def start_single_backfill_run(dag_id):
    """Start a backfill run for a single DAG."""
    _start_single_backfill_run(dag_id)


def _start_single_backfill_run(dag_id):
    """Start running a DAG as a backfill operation.

    Internal function that creates a backfill request for the specified DAG
    using the Airflow REST API. Uses global BACKFILL_START_DATE and
    BACKFILL_END_DATE constants for the backfill range. Only one backfill can
    run at a time per DAG.
    """
    backfill_response = requests.post(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/backfills",
        headers=DEFAULT_HEADERS,
        json={
            "dag_id": dag_id,
            "from_date": BACKFILL_START_DATE,
            "to_date": BACKFILL_END_DATE,
            "reprocess_behavior": "completed",
        },
    )
    # unprocessable, describe typical case
    if backfill_response.status_code == 422:
        raise ValueError(
            "Error 422: this probably means `schedule=None`, so backfill isn't a valid operation.",
        )
    elif backfill_response.status_code == 409:
        raise ValueError(
            "Error 409: this means there's already a backfill running, and only one can be scheduled at a time."
        )
    backfill_response.raise_for_status()
    backfill_setup = backfill_response.json()
    return backfill_setup


@cli.command()
@click.argument("dag_id")
def start_single_asset_run(dag_id: str):
    """Create a backfill asset for a single DAG."""
    return _start_single_asset_backfill_run(dag_id)


def _start_single_asset_backfill_run(dag_id: str):
    """Create a backfill asset for the specified DAG.

    Internal function that creates a manual DAG run with configuration for
    asset-based backfills. This is used for DAGs that generate assets and
    need special backfill handling.
    """
    backfill_response = requests.post(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}/dagRuns",
        headers=DEFAULT_HEADERS,
        json={
            "logical_date": datetime.now(tz=timezone(timedelta(0))).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "conf": {
                "start_date": str_to_date(BACKFILL_START_DATE),
                "end_date": str_to_date(BACKFILL_END_DATE),
            },
            "note": "run by CI/CD",
        },
    )
    backfill_response.raise_for_status()
    backfill_setup = backfill_response.json()
    return backfill_setup


def check_for_previous_run_to_end(
    dag_id: str,
    run_type: Literal["backfill", "manual", "asset_triggered"],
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
    existing_run = get_relevant_run(dag_id, run_type, ran_after)
    if existing_run is None:
        if verbose:
            click.echo("no previous job")
        return
    else:
        ValueError("Existing Dag run started since this script started. Re-run after it has completed.")


@cli.command()
@click.argument("dag_id")
@click.option(
    "--ran-after",
    "run_time",
    help="A datetime with the format YYYY-MM-DDTHH:MM:SS, giving the time after which jobs should be considered running, and we should wait for them to finish.",
)
@click.option("--verbose", is_flag=True, help="print messages")
@click.argument("run_type")
def watch_run(
    dag_id,
    ran_after: str,
    run_type: Literal["asset_triggered", "backfill", "manual"],
    max_wait_time_min: int = MAX_RUN_TIME_MIN,
    ping_interval_sec: int = PING_INTERVAL_SEC,
    verbose: bool = False,
) -> bool:
    """Monitor a DAG run until completion or timeout.

    CLI command that watches a specific DAG run and waits for it to complete
    (success or failure) or timeout.

    Parameters
    ----------
    dag_id : str
        The ID of the DAG to watch
    ran_after : str
        Timestamp string - only consider runs that started after this time
    run_type : Literal["asset_triggered", "rest_api", "backfill", "manual"]
        The type of run to monitor
    max_wait_time_min : int, optional
        Maximum time to wait in minutes, by default MAX_RUN_TIME_MIN
    ping_interval_sec : int, optional
        How often to check the status in seconds, by default PING_INTERVAL_SEC

    Returns
    -------
    bool
        True if the DAG completed successfully, False if it failed or timed out

    Raises
    ------
    SystemExit
        If running in GitHub Actions and the DAG fails or times out
    """
    return _watch_run(dag_id, ran_after, run_type, max_wait_time_min, ping_interval_sec, verbose)


def _watch_run(
    dag_id,
    ran_after: str,
    run_type: Literal["asset_triggered", "backfill", "manual"],
    max_wait_time_min: int = MAX_RUN_TIME_MIN,
    ping_interval_sec: int = PING_INTERVAL_SEC,
    verbose: bool = False,
) -> bool:
    """Monitor a DAG run for completion state.

    Internal function that continuously polls the Airflow API to check the
    status of a DAG run until it completes (success/failed) or times out.

    Parameters
    ----------
    dag_id : str
        The ID of the DAG to watch
    ran_after : str
        Timestamp string - only consider runs that started after this time
    run_type : Literal["asset_triggered", "backfill", "manual"]
        The type of run to monitor
    max_wait_time_min : int, optional
        Maximum time to wait in minutes, by default MAX_RUN_TIME_MIN
    ping_interval_sec : int, optional
        How often to check the status in seconds, by default PING_INTERVAL_SEC
    verbose : bool, optional
        Enable verbose logging, by default False

    Returns
    -------
    bool
        True if the DAG completed successfully, False if it failed or timed out
    """
    sec_elapsed = 0
    while sec_elapsed < max_wait_time_min * 60:
        rel_run = get_relevant_run(dag_id, run_type, ran_after)
        if rel_run is not None:
            state = rel_run["state"]
        else:
            state = "Not yet started."
            click.echo(state)
        if state == "success":
            return True
        elif state == "failed":
            if GITHUB_ACTION:
                sys.exit(1)
            return False
        if verbose:
            click.echo(f"sec: {sec_elapsed}, {state}")
        # those are the only finished states; if we don't get them, we wait for
        # it to finish
        time.sleep(ping_interval_sec)
        sec_elapsed += ping_interval_sec
    if GITHUB_ACTION:
        sys.exit(1)
    return False


def get_relevant_run(
    dag_id: str,
    run_type: Literal["asset_triggered", "backfill", "manual"],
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
    run_type : Literal["asset_triggered", "backfill", "manual"]
        The type of run to look for
    ran_after : str
        Timestamp string - only consider runs that started after this time

    Returns
    -------
    dict | None
        The DAG run information if found, None if no matching run exists
    """
    all_runs = requests.get(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}/dagRuns",
        headers=DEFAULT_HEADERS,
    )
    all_runs.raise_for_status()
    # convert to a datetime
    ran_after_dt = to_datetime(ran_after)
    for given_run in all_runs.json()["dag_runs"]:
        # getting the queued time in the right timezone is surprisingly complicated
        queued_at = to_datetime(given_run["queued_at"][:-8])
        # we assume that only one run is relevant

        if queued_at >= ran_after_dt and given_run["run_type"] == run_type:
            return given_run
    # it may have simply not started yet, in which case return a None
    return None


def reparse_dag(dag_id: str) -> None:
    """Force Airflow to reparse a DAG file to ensure latest code is used.

    Triggers a reparse operation for the specified DAG to ensure that any recent
    code changes are reflected in the Airflow environment. This is needed in
    astro specifically before running tests to guarantee we're testing the
    latest code. In that context we also include a delay to allow file
    synchronization to complete before attempting the reparse operation.
    """
    # wait for the files to sync to the remote
    time.sleep(FILE_UPLOAD_DELAY_SEC)
    details_response = requests.get(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}/details",
        headers=DEFAULT_HEADERS,
    )
    details_response.raise_for_status()
    file_token = details_response.json()["file_token"]

    reparse_response = requests.put(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/parseDagFile/{file_token}",
        headers=DEFAULT_HEADERS | {"Cache-Control": "no-cache"},
    )
    reparse_response.raise_for_status()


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
    _get_dag_groups(run_all, verbose)


def _get_dag_groups(run_all: bool, verbose: bool):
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
        - dags_to_run_standard_backfill: DAGs requiring standard backfill
        - dags_to_run_backfill_asset: DAGs requiring asset-based backfill
        - dags_to_watch: All DAGs that should be monitored for completion
    """
    # 1. get the folders where files have changed
    unique_directories = get_updated_directories()
    # 2. use tags to classify whether it depends/creates assets and those which
    # don't
    dags_to_run_standard_backfill, dags_to_run_asset_backfill, dags_to_watch = classify_dags(
        unique_directories, run_all=run_all, verbose=verbose
    )
    return dags_to_run_standard_backfill, dags_to_run_asset_backfill, dags_to_watch


@cli.command()
@click.argument("dag_id")
@click.option(
    "--ran-after",
    default=SCRIPT_START_TIME,
    help="A datetime with the format YYYY-MM-DDTHH:MM:SS, giving the time after which jobs should be considered running, and we should wait for them to finish.",
)
@click.option("--verbose", is_flag=True, help="print messages")
def setup_dag(dag_id: str, ran_after: str, verbose: bool) -> None:
    """Prepare a DAG for execution by parsing and checking for conflicts.

    CLI command that ensures a DAG is ready for execution by reparsing it
    and checking for any existing runs that might conflict with the new
    execution.

    Parameters
    ----------
    dag_id : str
        The ID of the DAG to set up
    ran_after : str
        Timestamp for checking existing runs, defaults to script start time
    verbose : bool
        Enable verbose output

    Raises
    ------
    ValueError
        If there's an existing run that would conflict
    """
    _setup_dag(dag_id, ran_after, verbose)


def _setup_dag(dag_id: str, ran_after: str, verbose: bool) -> None:
    """Prepare a DAG for execution by parsing and checking for running conflicts."""
    if verbose:
        click.echo(f"reparsing {dag_id}")
    # reparse to make sure the latest code is actually being used
    reparse_dag(dag_id)
    # make sure there isn't anything actively running so we're not colliding with other runs
    check_for_previous_run_to_end(dag_id, "backfill", ran_after, verbose=verbose)


@cli.command()
@click.option("--all", "run_all", is_flag=True, help="run all indicators, regardless of whether they have updated")
@click.option("--verbose", is_flag=True, help="print messages")
def local_run(run_all: bool, verbose: bool) -> None:
    """Replicate the full CI deployment behavior locally.

    CLI command that executes the complete deployment workflow locally,
    including DAG classification, setup, execution, and monitoring. This is
    useful for testing deployment changes before merging them. Note that your S3
    bucket/minio needs data for "2024-09-13T12:00:00" (or
    `DEVELOPMENT_BACKFILL_DATE_DICT[PIPELINE_ID]` if you set that) for the given
    dags.

    Parameters
    ----------
    run_all : bool
        Run all indicator DAGs regardless of changes
    verbose : bool
        Enable detailed output throughout the process

    Notes
    -----
    For local testing, you may want to set DEFAULT_LOCAL_SCHEDULE to
    DEFAULT_DEVELOPMENT_SCHEDULE.
    """
    if verbose:
        click.echo(f"starting at {SCRIPT_START_TIME}")
        click.echo(
            "Note that this may run better if you set DEFAULT_LOCAL_SCHEDULE to DEFAULT_DEVELOPMENT_SCHEDULE if you are in a local rather than development environment."
        )
    ran_after = SCRIPT_START_TIME

    click.echo("finding the updated directories")
    # 1. get the folders where files have changed
    # 2. use tags to classify whether it depends/creates assets and those which
    # don't
    dags_to_run_standard_backfill, dags_to_run_asset_backfill, dags_to_watch = _get_dag_groups(run_all, verbose)
    click.echo(f"running direct backfill on {dags_to_run_standard_backfill}")
    click.echo(f"running a backfill asset on {dags_to_run_asset_backfill}")
    click.echo(f"watching {dags_to_watch}")

    # 3. reparse to make sure the latest code is actually being used
    # all of them need to be reparsed
    for dag_id in dags_to_watch:
        _setup_dag(dag_id, ran_after, verbose)

    # 4. actually start them running
    # 4a. pipelines not using assets use a standard backfill run
    for dag_id in dags_to_run_standard_backfill:
        click.echo(f"running backfill on {dag_id}")
        _start_single_backfill_run(dag_id)

    # 4b. pipelines with assets have a separate dag for running backfill, and we're triggering a new run of that
    for dag_id in dags_to_run_asset_backfill:
        click.echo(f"creating backfill asset on {dag_id}")
        _start_single_asset_backfill_run(dag_id)

    # 5. wait for the dags to finish, and make sure they've all succeeded
    for dag_id in dags_to_watch:
        click.echo(f"watching {dag_id} for completion")
        if dag_id in dags_to_run_standard_backfill:
            run_type = "backfill"
        elif dag_id in dags_to_run_asset_backfill:
            run_type = "manual"
        else:
            # runs triggered indirectly via assets
            run_type = "asset_triggered"
        assert _watch_run(dag_id, ran_after, run_type, verbose=verbose)


if __name__ == "__main__":
    cli()
