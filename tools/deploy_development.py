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
  trigger-and-wait               Trigger an arbitrary DAG and optionally block...
"""

# /usr/bin/env python3
import json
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
# Prefer the generic DEPLOYMENT_URL / ASTRO_API_TOKEN names so this script runs
# unchanged across environments — the staging/production/forecasting deploy
# workflows set those (they were what run_migrations.py read) while the dev
# workflow sets both. Fall back to the development-specific names for compatibility.
DEPLOYMENT_URL = os.getenv("DEPLOYMENT_URL") or os.getenv("EPIDATA_ETL_DEVELOPMENT_DEPLOYMENT_URL") or "localhost"
MAX_WAIT_START_TIME_MIN = 3
MAX_RUN_TIME_MIN = 10
PING_INTERVAL_SEC = 10
# How long to wait for the dag-processor to re-parse a DAG after a forced
# reparse before giving up and failing the trigger.
DAG_PARSE_TIMEOUT_SEC = 120
DAG_PARSE_POLL_INTERVAL_SEC = 5
# After a deploy, Astro's dag-processor re-registers DAGs asynchronously, so a
# freshly-added DAG 404s on the REST API until parsing finishes. Poll for it to
# appear rather than failing the first call (used by --register-gate, e.g. for a
# newly-added delphi_migrate).
DAG_REGISTER_TIMEOUT_SEC = 300
DAG_REGISTER_POLL_INTERVAL_SEC = 10
# Generous ceiling for a triggered run to reach a terminal state when we block on
# it. Migrations/geomap reloads are normally fast, but an index build or a large
# crosswalk reload can run long; we'd rather wait than fail a good run.
RUN_TERMINAL_TIMEOUT_MIN = 60
RUN_TERMINAL_POLL_INTERVAL_SEC = 10
TERMINAL_RUN_STATES = {"success", "failed"}
# Quiet-window gate: wait for in-flight asset_consumer pipelines to drain before
# triggering a destructive geomap rebuild or a schema migration. "queued" counts
# as busy — a queued run can start the instant we stop looking.
QUIET_WINDOW_TIMEOUT_MIN = 60
QUIET_WINDOW_POLL_INTERVAL_SEC = 30
IN_FLIGHT_RUN_STATES = ("queued", "running")
# Local dev talks to Airflow on :8080; a remote Astro deployment is fronted on 443
# with no explicit port. Honor AIRFLOW__API__PORT when set (even to empty, as the
# dev workflow does), otherwise infer from whether we're pointed at localhost. This
# keeps trigger-and-wait working in the forecasting workflows, which set no port.
_port = os.getenv("AIRFLOW__API__PORT")
if _port is None:
    _port = "8080" if DEPLOYMENT_URL in ("localhost", "127.0.0.1") else ""
PORT = f":{_port}" if _port else ""
SCRIPT_START_TIME = datetime.now(tz=timezone(timedelta(0))).strftime(GLOBAL_CONST.VERBOSE_TIMESTAMP_DATETIME_FORMAT)
ASTRO_API_TOKEN = os.getenv("ASTRO_API_TOKEN") or os.getenv("EPIDATA_ETL_DATA_OPS_WORKSPACE_AUTHOR_TOKEN")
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
    run = _post_dag_run(dag_id, conf, f"{dag_type} run by CD/CI: {commit_link}")
    if run is None:
        click.echo(f"{dag_id} already triggered for this logical_date (idempotent retry); skipping")
        return None
    click.echo(f"triggering {dag_id} dag with force download set to {conf['force_download_new']}")
    return run


def _post_dag_run(dag_id: str, conf: dict, note: str) -> dict | None:
    """POST a dagRun trigger; idempotent on its fixed logical_date.

    Returns the created run dict, or None when the server reports 409 — a run
    already exists for this logical_date. The body carries a single logical_date,
    so a SESSION retry after a lost response reuses it and can only 409, never
    double-trigger (see _build_retrying_session). Callers that then need to *wait*
    on the run can recover the existing one with _get_latest_run.
    """
    response = SESSION.post(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}/dagRuns",
        headers=DEFAULT_HEADERS,
        json={
            "logical_date": datetime.now(tz=timezone(timedelta(0))).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "conf": conf,
            "note": note,
        },
    )
    if response.status_code == 409:
        return None
    response.raise_for_status()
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
        "userid": "ci_cd",  # Backfill DAGs require userid with no default.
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


@cli.command("trigger-and-wait")
@click.argument("dag_id")
@click.option("--conf", default=None, help='JSON object passed as the run conf, e.g. \'{"dry_run": false}\'.')
@click.option("--note", default=None, help="Note attached to the triggered run.")
@click.option(
    "--register-gate",
    is_flag=True,
    help="Wait for the DAG to register (404->200) before triggering; for newly-added DAGs.",
)
@click.option("--unpause", is_flag=True, help="Unpause the DAG before triggering (new DAGs are created paused).")
@click.option("--wait", is_flag=True, help="Block until the run is terminal; exit nonzero if it failed.")
@click.option(
    "--quiet-window",
    is_flag=True,
    help="Before triggering, wait until no asset_consumer pipeline DAGs are queued/running.",
)
def trigger_and_wait(
    dag_id: str,
    conf: str | None,
    note: str | None,
    register_gate: bool,
    unpause: bool,
    wait: bool,
    quiet_window: bool,
):
    """Trigger an arbitrary DAG over REST and optionally block on its result.

    The shared CI primitive behind the geomap crosswalk reload and the schema-
    migration trigger: gate on readiness, optionally wait for a quiet window, fire
    one idempotent run, then (with --wait) poll to a terminal state and fail the
    deploy if the run failed.

    Examples:
        trigger-and-wait geomap --quiet-window --wait
        trigger-and-wait delphi_migrate --register-gate --unpause --quiet-window --wait --conf '{"dry_run": false}'
    """
    _trigger_and_wait(dag_id, conf, note, register_gate, unpause, wait, quiet_window)


def _trigger_and_wait(
    dag_id: str,
    conf: str | None,
    note: str | None,
    register_gate: bool,
    unpause: bool,
    wait: bool,
    quiet_window: bool,
) -> None:
    conf_dict = json.loads(conf) if conf else {}

    # A brand-new DAG 404s until Astro registers it post-deploy; wait for it first.
    if register_gate:
        wait_for_dag_registered(dag_id)
    if unpause:
        unpause_dag(dag_id)
    # Never trigger against stale code: block until the freshly deployed file is
    # re-parsed (this also confirms the DAG is queryable, past mere registration).
    wait_for_dag_parsed(dag_id)

    # Start a destructive run (geomap rebuild / migration) only once consumer
    # pipelines are idle. Checked last, right before the trigger, to minimize the
    # gap between "window clear" and "run created".
    if quiet_window:
        wait_for_quiet_window(dag_id)

    run = _post_dag_run(dag_id, conf_dict, note or f"trigger-and-wait by CD/CI ({dag_id})")
    if run is None:
        # 409: a run already exists for this logical_date (idempotent SESSION
        # retry). If we still need to wait, recover the existing run handle.
        click.echo(f"{dag_id} already triggered for this logical_date (idempotent retry)")
        run = _get_latest_run(dag_id) if wait else None
    else:
        click.echo(f"triggered {dag_id} run {run['dag_run_id']!r}")

    if not wait:
        return

    run_id = run["dag_run_id"]
    click.echo(f"polling {dag_id} {run_id} for completion...")
    if not wait_for_run_terminal(dag_id, run_id):
        raise click.ClickException(f"{dag_id} run {run_id} did not succeed")
    click.echo(f"{dag_id} run {run_id} succeeded")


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


def wait_for_dag_registered(
    dag_id: str,
    timeout_sec: int = DAG_REGISTER_TIMEOUT_SEC,
    interval_sec: int = DAG_REGISTER_POLL_INTERVAL_SEC,
) -> None:
    """Block until the DAG exists in the API, tolerating post-deploy registration lag.

    A brand-new DAG (e.g. delphi_migrate on the deploy that first ships it) 404s
    until Astro's dag-processor re-parses and registers it. 404 means "not parsed
    yet" — keep waiting; anything else non-transient (401/403/...) won't fix itself,
    so surface it. SESSION already retries 5xx/429, so those don't reach here.
    """
    deadline = time.monotonic() + timeout_sec
    while True:
        response = SESSION.get(f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}", headers=DEFAULT_HEADERS)
        if response.status_code == 200:
            return
        if response.status_code != 404:
            response.raise_for_status()
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{dag_id} not registered after {timeout_sec}s; the deploy may not have propagated")
        click.echo(f"  waiting for {dag_id} to register after deploy...")
        time.sleep(interval_sec)


def unpause_dag(dag_id: str) -> None:
    """Unpause a DAG so a triggered run can actually start.

    Airflow creates new DAGs paused by default, and a run triggered on a paused
    DAG sits queued forever. Idempotent: PATCHing is_paused=False on an already-
    active DAG is a no-op.
    """
    response = SESSION.patch(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}",
        headers=DEFAULT_HEADERS,
        json={"is_paused": False},
    )
    response.raise_for_status()


def _get_latest_run(dag_id: str) -> dict:
    """Return the most recently-triggered run for a DAG.

    Used to recover a run handle on the 409 (idempotent-retry) path, where the
    trigger we just issued already created a run we couldn't read back.
    """
    response = SESSION.get(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}/dagRuns",
        headers=DEFAULT_HEADERS,
        params={"order_by": ["-run_after"], "limit": 1},
    )
    response.raise_for_status()
    runs = response.json()["dag_runs"]
    if not runs:
        raise RuntimeError(f"no runs found for {dag_id} to wait on")
    return runs[0]


def wait_for_run_terminal(
    dag_id: str,
    run_id: str,
    timeout_min: int = RUN_TERMINAL_TIMEOUT_MIN,
    interval_sec: int = RUN_TERMINAL_POLL_INTERVAL_SEC,
) -> bool:
    """Poll a DAG run until it reaches a terminal state; return True on success.

    Blocks until the run is success/failed (or the timeout fires). Returns False
    on a failed run so the caller can fail the deploy. Times out as a failure too —
    a run that never finishes is not a passing deploy.
    """
    deadline = time.monotonic() + timeout_min * 60
    while time.monotonic() < deadline:
        time.sleep(interval_sec)
        response = SESSION.get(
            f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/{dag_id}/dagRuns/{run_id}",
            headers=DEFAULT_HEADERS,
        )
        response.raise_for_status()
        state = response.json()["state"]
        click.echo(f"  {dag_id} {run_id}: {state}")
        if state in TERMINAL_RUN_STATES:
            return state == "success"
    click.echo(f"timed out after {timeout_min} min waiting for {dag_id} {run_id} to finish", err=True)
    return False


def get_in_flight_consumer_dags(exclude_dag_id: str | None = None) -> list[str]:
    """Return asset_consumer pipeline DAGs that currently have a queued/running run.

    The CI-side quiet-window probe: ask the Airflow REST API (with the deploy
    token already held in SESSION) which consumer pipelines are in flight. This is
    the same "is anything running?" question the geo3/migrations2 experiments tried
    to answer from *inside* a worker task; asking it here, from the deploy hook,
    sidesteps the in-worker connection/auth problems that stalled those.
    """
    candidate_ids = get_current_pipeline_dags()
    if exclude_dag_id:
        candidate_ids = [d for d in candidate_ids if d != exclude_dag_id]
    if not candidate_ids:
        return []
    # "~" is Airflow's all-DAGs wildcard; the dag_ids in the body do the filtering
    # and the state filter runs server-side (no client pagination over every run).
    response = SESSION.post(
        f"{http}://{DEPLOYMENT_URL}{PORT}/api/v2/dags/~/dagRuns/list",
        headers=DEFAULT_HEADERS,
        json={"dag_ids": candidate_ids, "states": list(IN_FLIGHT_RUN_STATES)},
    )
    response.raise_for_status()
    return sorted({r["dag_id"] for r in response.json().get("dag_runs", [])})


def wait_for_quiet_window(
    exclude_dag_id: str,
    timeout_min: int = QUIET_WINDOW_TIMEOUT_MIN,
    interval_sec: int = QUIET_WINDOW_POLL_INTERVAL_SEC,
) -> None:
    """Block until no asset_consumer pipeline DAGs are queued/running.

    Gates a destructive geomap rebuild or a schema migration so it *starts* while
    the consumer pipelines are idle. This narrows — does not fully close — the race
    with a pipeline triggered from outside this deploy, but the residual is small:

    - geomap: the rebuild takes ~30s, so a pipeline that slips in just after the
      window clears almost never reaches its geomapping step before the refresh
      finishes.
    - migrations: they take the versioning advisory lock, and any run started
      *after* the migration queues behind it; only a run already in flight at
      trigger time is a concern, which this window waits out.

    Times out as a failure: if pipelines never go idle, the destructive op is held
    back and the deploy fails rather than running it over live ingest.
    """
    deadline = time.monotonic() + timeout_min * 60
    while True:
        in_flight = get_in_flight_consumer_dags(exclude_dag_id)
        if not in_flight:
            click.echo("quiet window: no asset_consumer pipelines in flight")
            return
        if time.monotonic() >= deadline:
            raise click.ClickException(
                f"asset_consumer pipelines still in flight after {timeout_min} min: {in_flight}; "
                f"not triggering {exclude_dag_id} over live ingest"
            )
        click.echo(f"  waiting for quiet window; in-flight consumer DAGs: {in_flight}")
        time.sleep(interval_sec)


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
