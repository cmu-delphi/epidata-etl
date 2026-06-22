"""Trigger an Airflow DAG over REST and optionally block on its result.

The shared CI primitive behind the geomap crosswalk reload and the schema-
migration trigger, used by .github/workflows/deploy-development.yml,
deploy-production.yml, and deploy-experimental.yml.

Commands:
  trigger-and-wait  Trigger an arbitrary DAG and optionally block on it.
"""

import json
import os
import time
from datetime import datetime, timedelta, timezone

import click
import dags.common.core.constants as GLOBAL_CONST
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# to understand this script, it is probably useful to reference the Airflow REST API documentation at https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html#operation/bulk_variables

# Prefer the generic DEPLOYMENT_URL / ASTRO_API_TOKEN names so this script runs
# unchanged across environments — the staging/production/forecasting deploy
# workflows set those (they were what run_migrations.py read) while the dev
# workflow sets both. Fall back to the development-specific names for compatibility.
DEPLOYMENT_URL = os.getenv("DEPLOYMENT_URL") or os.getenv("EPIDATA_ETL_DEVELOPMENT_DEPLOYMENT_URL") or "localhost"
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
ASTRO_API_TOKEN = os.getenv("ASTRO_API_TOKEN") or os.getenv("EPIDATA_ETL_DATA_OPS_WORKSPACE_AUTHOR_TOKEN")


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
    """Trigger an Airflow DAG over REST and optionally block on its result."""
    pass


def _parse_api_datetime(timestamp: str) -> datetime:
    """Parse an Airflow REST API ISO-8601 timestamp into an aware datetime.

    The API returns values like ``2024-01-01T12:00:00.123456Z``; fromisoformat
    accepts the offset form, so we normalize a trailing ``Z`` to ``+00:00``.
    """
    return datetime.fromisoformat(timestamp.replace("Z", "+00:00"))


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


@cli.command("trigger-and-wait")
@click.argument("dag_id")
@click.option("--conf", default=None, help="JSON object passed as the run conf, e.g. '{\"dry_run\": false}'.")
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


def get_current_pipeline_dags() -> list[str]:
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


if __name__ == "__main__":
    cli()
