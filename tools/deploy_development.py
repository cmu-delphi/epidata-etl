"""deploy to development and run tests."""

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
from dotenv import load_dotenv
from git import Repo

# to understand this script, it is probably useful to reference the Airflow REST API documentation at https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html#operation/bulk_variables

os.getcwd()
os.chdir("/home/dsweber/allHail/delphi/epidata-etl")
load_dotenv(".env/.dev.env")
BACKFILL_START_DATE = "2024-09-13T00:00:00Z"
BACKFILL_END_DATE = "2024-09-14T00:00:00Z"
GITHUB_ACTION = os.getenv("IN_GITHUB_ACTION", False)
DEPLOYMENT_URL = os.getenv("EPIDATA_ETL_DEVELOPMENT_DEPLOYMENT_URL", "localhost")
MAX_RUN_TIME_MIN = 25
PING_INTERVAL_SEC = 10
PORT = os.getenv("AIRFLOW__API__PORT", "8080")
ASTRO_API_TOKEN = os.getenv("EPIDATA_ETL_DATA_OPS_WORKSPACE_AUTHOR_TOKEN")
SCRIPT_START_TIME = datetime.now(tz=timezone(timedelta(0))).strftime(GLOBAL_CONST.VERBOSE_TIMESTAMP_DATETIME_FORMAT)
# switch the context based on the deployment url
if DEPLOYMENT_URL != "localhost":
    ASTRO_API_TOKEN = os.getenv("EPIDATA_ETL_DATA_OPS_WORKSPACE_AUTHOR_TOKEN")
    http = "https"
    FILE_UPLOAD_DELAY_SEC = 60
else:
    # if this is local, we need to make our own token
    auth_response = requests.post(
        f"http://{DEPLOYMENT_URL}:{PORT}/auth/token",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        # these are the default for local deployments
        data={"username": "admin", "password": "admin"},
    )
    ASTRO_API_TOKEN = auth_response.json().get("access_token")
    http = "http"
    # no need to wait for files to upload if we're on localhost
    FILE_UPLOAD_DELAY_SEC = 0
DEFAULT_HEADERS = {"Accept": "application/json", "Authorization": f"Bearer {ASTRO_API_TOKEN}"}


@click.group()
def cli():
    pass


def to_datetime(timestamp: str) -> datetime:
    return datetime.strptime(timestamp, GLOBAL_CONST.VERBOSE_TIMESTAMP_DATETIME_FORMAT).replace(
        tzinfo=timezone(timedelta(0))
    )


def from_datetime(timestamp: datetime) -> str:
    return timestamp.strftime(GLOBAL_CONST.VERBOSE_TIMESTAMP_DATETIME_FORMAT)


def str_to_date(timestamp: str) -> str:
    """convert airflow ideomatic string timestamp to a date."""
    return to_datetime(timestamp[:-1]).strftime("%Y-%m-%d")


def get_updated_directories(source=".") -> set:
    repo = Repo(source)
    assert not repo.bare
    files_changed = repo.git.diff("HEAD~1..HEAD", name_only=True).split("\n")

    return set([os.path.dirname(filename) for filename in files_changed])


def classify_dags(unique_directories: set, run_all: bool, verbose=False):
    """determine whether and/or how each dag needs to run."""
    # if the common utils have updated, we're rerunning all indicators, b/c code
    # inspection is a can of worms
    for directory in unique_directories:
        dir_in_common = re.search("dags/common", directory)
        if dir_in_common is not None:
            run_all = True
            break
    if verbose:
        click.echo(f"Running everything? {run_all}")
    dags_response = requests.get(
        f"{http}://{DEPLOYMENT_URL}:{PORT}/api/v2/dags",
        headers=DEFAULT_HEADERS,
    )
    dags_response.raise_for_status()
    dag_list = dags_response.json()["dags"]
    updated_dags = []
    dags_to_run_asset = []
    dags_to_run_backfill = []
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
            for unique_dir in unique_directories:
                dag["updated"] = re.search(dag["source_directory"], unique_dir) is not None
                if dag["updated"]:
                    updated_dags.append(dag)
                    break
        if dag["updated"]:
            if GLOBAL_CONST.TAG_ASSET_GENERATOR in dag["tag_names"]:
                if GLOBAL_CONST.TAG_BACKFILL in dag["tag_names"]:
                    # run and watch these; they use a stand-alone dag to do backfill
                    dags_to_run_asset.append(dag["dag_id"])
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
                dags_to_run_backfill.append(dag["dag_id"])
                dags_to_watch.append(dag["dag_id"])
    if GITHUB_ACTION or verbose:
        click.echo(f"dags_to_run_backfill={dags_to_run_backfill}")
        click.echo(f"dags_to_run_asset={dags_to_run_asset}")
        click.echo(f"dags_to_watch={dags_to_watch}")

    return dags_to_run_backfill, dags_to_run_asset, dags_to_watch


@cli.command()
@click.argument("dag_id")
def start_single_backfill_run(dag_id):
    """start running dag_id as backfill"""
    _start_single_backfill_run(dag_id)


def _start_single_backfill_run(dag_id):
    """start running dag_id as backfill"""
    backfill_response = requests.post(
        f"{http}://{DEPLOYMENT_URL}:{PORT}/api/v2/backfills",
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
    """create a backfill asset for dag_id."""
    return _start_single_asset_run(dag_id)


def _start_single_asset_run(dag_id: str):
    """create a backfill asset for dag_id."""
    backfill_response = requests.post(
        f"{http}://{DEPLOYMENT_URL}:{PORT}/api/v2/dags/{dag_id}/dagRuns",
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
    run_type: Literal["backfill", "manual", "asset"],
    ran_after: str,
    verbose: bool = False,
) -> None:
    """Check to see if there's a run already happening, and if so error out."""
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
@click.argument("run_type")
def watch_run(
    dag_id,
    ran_after: str,
    run_type: Literal["asset_triggered", "rest_api", "backfill", "manual"],
    max_wait_time_min: int = MAX_RUN_TIME_MIN,
    ping_interval_sec: int = PING_INTERVAL_SEC,
) -> bool:
    """observe dag_id for a completion state"""
    return _watch_run(dag_id, ran_after, run_type, max_wait_time_min, ping_interval_sec)


def _watch_run(
    dag_id,
    ran_after: str,
    run_type: Literal["asset_triggered", "backfill", "manual"],
    max_wait_time_min: int = MAX_RUN_TIME_MIN,
    ping_interval_sec: int = PING_INTERVAL_SEC,
    verbose: bool = False,
) -> bool:
    """observe dag_id for a completion state"""
    sec_elapsed = 0
    while sec_elapsed < max_wait_time_min * 60:
        rel_run = get_relevant_run(dag_id, run_type, ran_after, verbose=verbose)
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
    """Get the runs for `dag_id` of the given `run_type` that happened after `ran_after`.

    We don't have a great way of getting a stable handle to the DAG runs we need
    to watch; the standard backfill triggered runs don't give enough detail in
    `Get Backfill`, while the asset triggered runs don't give a way to get
    events associated with assets. To get around this, we look for runs that have occured since the given time. It it thus important to not schedule runs of that type while one is already occuring!"""

    all_runs = requests.get(
        f"{http}://{DEPLOYMENT_URL}:{PORT}/api/v2/dags/{dag_id}/dagRuns",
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
    """Make sure that the dag is actually parsed before we run."""
    # wait for the files to sync to the remote
    time.sleep(FILE_UPLOAD_DELAY_SEC)
    details_response = requests.get(
        f"{http}://{DEPLOYMENT_URL}:{PORT}/api/v2/dags/{dag_id}/details",
        headers=DEFAULT_HEADERS,
    )
    details_response.raise_for_status()
    file_token = details_response.json()["file_token"]

    reparse_response = requests.put(
        f"{http}://{DEPLOYMENT_URL}:{PORT}/api/v2/parseDagFile/{file_token}",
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
    """Classify the indicator dags by how and if they should be run."""
    _get_dag_groups(run_all, verbose)


def _get_dag_groups(run_all: bool, verbose: bool):
    """Classify the indicator dags by how and if they should be run."""
    # 1. get the folders where files have changed
    unique_directories = get_updated_directories()
    # 2. use tags to classify whether it depends/creates assets and those which
    # don't
    dags_to_run_backfill, dags_to_run_asset, dags_to_watch = classify_dags(
        unique_directories, run_all=run_all, verbose=verbose
    )
    return dags_to_run_backfill, dags_to_run_asset, dags_to_watch


@cli.command()
@click.argument("dag_id")
@click.option(
    "--ran_after",
    default=SCRIPT_START_TIME,
    help="A datetime with the format YYYY-MM-DDTHH:MM:SS, giving the time after which jobs should be considered running, and we should wait for them to finish.",
)
@click.option("--verbose", is_flag=True, help="print messages")
def setup_dag(dag_id: str, ran_after: str, verbose: bool) -> None:
    """parse the dags and check if it's running."""
    _setup_dag(dag_id, ran_after, verbose)


def _setup_dag(dag_id: str, ran_after: str, verbose: bool) -> None:
    """parse the dags and check if it's running."""
    if verbose:
        click.echo(f"reparsing {dag_id}")
    # reparse to make sure the latest code is actually being used
    reparse_dag(dag_id)
    # make sure there isn't anything actively running so we're not colliding with other runs
    check_for_previous_run_to_end(dag_id, "backfill", ran_after, verbose=verbose)


@cli.command()
@click.option("--all", "run_all", is_flag=True, help="runn all indicators, regardless of whether they have updated")
@click.option("--verbose", is_flag=True, help="print messages")
def local_run(run_all: bool, verbose: bool) -> None:
    """Replicate the behavior in CI.

    We don't use this function in CI so we can separate out components to debug what's wrong where a bit easier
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
    dags_to_run_backfill, dags_to_run_asset, dags_to_watch = _get_dag_groups(run_all, verbose)
    click.echo(f"running direct backfill on {dags_to_run_backfill}")
    click.echo(f"running a backfill asset on {dags_to_run_asset}")
    click.echo(f"watching {dags_to_watch}")

    # 3. reparse to make sure the latest code is actually being used
    # all of them need to be reparsed
    for dag_id in dags_to_watch:
        _setup_dag(dag_id, ran_after, verbose)

    # 4. actually start them running
    # 4a. pipelines not using assets use a standard backfill run
    for dag_id in dags_to_run_backfill:
        click.echo(f"running backfill on {dag_id}")
        backfill_setup = _start_single_backfill_run(dag_id)

    # 4b. pipelines with assets have a separate dag for running backfill, and we're triggering a new run of that
    for dag_id in dags_to_run_asset:
        click.echo(f"creating backfill asset on {dag_id}")
        backfill_setup = _start_single_asset_run(dag_id)

    # 5. wait for the dags to finish, and make sure they've all succeeded
    for dag_id in dags_to_watch:
        click.echo(f"watching {dag_id} for completion")
        if dag_id in dags_to_run_backfill:
            run_type = "backfill"
        elif dag_id in dags_to_run_asset:
            run_type = "manual"
        else:
            # runs triggered indirectly via assets
            run_type = "asset_triggered"
        assert _watch_run(dag_id, ran_after, run_type, verbose=verbose)


if __name__ == "__main__":
    cli()
