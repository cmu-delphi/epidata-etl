"""`etl airflow`: a small Airflow REST client and the CI trigger command.

The Airflow REST API reference is at
https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html.
tests/tools/test_airflow_client_integration.py pins the responses this client relies on.
"""

import json
import os
import time
from datetime import datetime, timezone
from typing import Literal, Optional

import requests
import typer
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

app = typer.Typer(help="Airflow: trigger DAG runs over REST.", no_args_is_help=True)

# Copied from dags/common/core/constants.py, which imports airflow.sdk and so can't be imported here.
TAG_ASSET_CONSUMER = "asset_consumer"

# How long to wait for the dag-processor to re-parse a DAG after a forced reparse.
DAG_PARSE_TIMEOUT_SEC = 120
DAG_PARSE_POLL_INTERVAL_SEC = 5
# After a deploy, Astro's dag-processor re-registers DAGs asynchronously, so a
# freshly-added DAG 404s on the REST API until parsing finishes.
DAG_REGISTER_TIMEOUT_SEC = 300
DAG_REGISTER_POLL_INTERVAL_SEC = 10
# Generous ceiling for a triggered run to finish: an index build or a large
# crosswalk reload can run long, and we'd rather wait than fail a good run.
RUN_TERMINAL_TIMEOUT_MIN = 60
RUN_TERMINAL_POLL_INTERVAL_SEC = 10
TERMINAL_RUN_STATES = {"success", "failed"}
# "queued" counts as busy: a queued run can start the instant we stop looking.
IN_FLIGHT_RUN_STATES = ("queued", "running")
QUIET_WINDOW_TIMEOUT_MIN = 60
QUIET_WINDOW_POLL_INTERVAL_SEC = 30
# Abort a wait when no task finishes and no run changes state for this long. Catches worker-slot
# starvation (e.g. poke-mode sensors holding every slot while the runs they wait on stay scheduled).
STALL_TIMEOUT_MIN = 15
FINISHED_TASK_STATES = ["success", "failed", "skipped", "upstream_failed"]


def _build_retrying_session() -> requests.Session:
    """A Session that retries transient failures against the Airflow/Astro API.

    POST is retried too (urllib3 omits it by default). A retried trigger reuses the
    same body, so its logical_date is fixed and a retry after a lost response can
    only 409, never double-trigger. Connection errors retry automatically.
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


def _parse_api_datetime(timestamp: str) -> datetime:
    """Parse an API timestamp like ``2024-01-01T12:00:00.123Z`` into an aware datetime."""
    return datetime.fromisoformat(timestamp.replace("Z", "+00:00"))


class AirflowClient:
    """Airflow REST client. No network calls until the first request.

    With no token, the first request logs in as admin/admin, which is what the
    local stack's SimpleAuthManager accepts.
    """

    def __init__(self, base_url: str, token: Optional[str] = None):
        self.base_url = base_url.rstrip("/")
        self._token = token
        self.session = _build_retrying_session()

    @classmethod
    def from_env(cls) -> "AirflowClient":
        """Build a client from the deploy workflows' env vars, defaulting to local Airflow.

        DEPLOYMENT_URL / ASTRO_API_TOKEN are the generic names the deploy workflows
        set; the development-specific names are fallbacks. Local Airflow listens on
        :8080, while a remote Astro deployment is on 443 with no explicit port.
        AIRFLOW__API__PORT overrides that, even when set to empty.
        """
        host = os.getenv("DEPLOYMENT_URL") or os.getenv("EPIDATA_ETL_DEVELOPMENT_DEPLOYMENT_URL") or "localhost"
        port = os.getenv("AIRFLOW__API__PORT")
        if port is None:
            port = "8080" if host in ("localhost", "127.0.0.1") else ""
        token = os.getenv("ASTRO_API_TOKEN") or os.getenv("EPIDATA_ETL_DATA_OPS_WORKSPACE_AUTHOR_TOKEN")
        scheme = "https" if token else "http"
        return cls(f"{scheme}://{host}{f':{port}' if port else ''}", token)

    @property
    def headers(self) -> dict:
        if self._token is None:
            resp = self.session.post(
                f"{self.base_url}/auth/token",
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                data={"username": "admin", "password": "admin"},
                timeout=30,
            )
            resp.raise_for_status()
            self._token = resp.json()["access_token"]
        return {"Accept": "application/json", "Authorization": f"Bearer {self._token}"}

    def request(self, method: str, path: str, *, headers: Optional[dict] = None, **kwargs) -> requests.Response:
        """Send a request to PATH under the base URL and return the raw response."""
        kwargs.setdefault("timeout", 30)
        return self.session.request(method, f"{self.base_url}{path}", headers=self.headers | (headers or {}), **kwargs)

    def _json(self, method: str, path: str, **kwargs) -> dict:
        resp = self.request(method, path, **kwargs)
        resp.raise_for_status()
        return resp.json()

    def run_url(self, dag_id: str, run_id: str) -> str:
        return f"{self.base_url}/dags/{dag_id}/runs/{run_id}"

    # ── DAGs ──────────────────────────────────────────────────────────────────

    def get_dag(self, dag_id: str) -> dict:
        """DAG details (file_token, last_parsed_time, is_paused, ...)."""
        return self._json("GET", f"/api/v2/dags/{dag_id}")

    def reparse(self, dag_id: str) -> None:
        """Queue a reparse of DAG_ID's file. Doesn't wait; see wait_parsed."""
        file_token = self.get_dag(dag_id)["file_token"]
        if file_token is None or file_token == "null":
            raise ValueError(f"file_token has no value for {dag_id}")
        resp = self.request("PUT", f"/api/v2/parseDagFile/{file_token}", headers={"Cache-Control": "no-cache"})
        # Reparse requests are keyed by file, so a 409 means one is already pending for
        # this file (a retry after a lost response, or a sibling DAG in the same file).
        if resp.status_code == 409:
            return
        resp.raise_for_status()

    def wait_parsed(
        self, dag_id: str, timeout_sec: int = DAG_PARSE_TIMEOUT_SEC, interval_sec: int = DAG_PARSE_POLL_INTERVAL_SEC
    ) -> None:
        """Force a reparse and block until last_parsed_time moves past its value before the request.

        Comparing against the prior value, not wall-clock "now", avoids clock skew
        between this machine and the Airflow server.
        """
        previous = self.get_dag(dag_id).get("last_parsed_time")
        previous_dt = _parse_api_datetime(previous) if previous else None
        self.reparse(dag_id)

        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            current = self.get_dag(dag_id).get("last_parsed_time")
            current_dt = _parse_api_datetime(current) if current else None
            # A brand-new DAG has no prior parse, so any parse counts.
            if current_dt is not None and (previous_dt is None or current_dt > previous_dt):
                typer.echo(f"{dag_id} re-parsed at {current}")
                return
            time.sleep(interval_sec)
        raise TimeoutError(f"timed out after {timeout_sec}s waiting for {dag_id} to be re-parsed")

    def wait_registered(
        self,
        dag_id: str,
        timeout_sec: int = DAG_REGISTER_TIMEOUT_SEC,
        interval_sec: int = DAG_REGISTER_POLL_INTERVAL_SEC,
    ) -> None:
        """Block until DAG_ID exists in the API. 404 means "not parsed yet"; other errors raise."""
        deadline = time.monotonic() + timeout_sec
        while True:
            resp = self.request("GET", f"/api/v2/dags/{dag_id}")
            if resp.status_code == 200:
                return
            if resp.status_code != 404:
                resp.raise_for_status()
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{dag_id} not registered after {timeout_sec}s; the deploy may not have propagated")
            typer.echo(f"  waiting for {dag_id} to register after deploy...")
            time.sleep(interval_sec)

    def unpause(self, dag_id: str) -> None:
        """Unpause DAG_ID. New DAGs start paused, and a run on a paused DAG never starts."""
        self._json("PATCH", f"/api/v2/dags/{dag_id}", json={"is_paused": False})

    def consumer_dags(self) -> list[str]:
        """Pipeline DAGs tagged asset_consumer, including under-construction ones that can still be running."""
        dags = self._json("GET", "/api/v2/dags", params={"tags": TAG_ASSET_CONSUMER, "limit": 200})["dags"]
        return [d["dag_id"] for d in dags]

    # ── Runs ──────────────────────────────────────────────────────────────────

    def trigger(
        self,
        dag_id: str,
        conf: Optional[dict] = None,
        note: Optional[str] = None,
        logical_date: Optional[str] = None,
        on_conflict: Literal["reuse", "replace"] = "reuse",
    ) -> dict:
        """Create a run of DAG_ID and return it. LOGICAL_DATE defaults to now (ISO-8601).

        A 409 means a run already exists for that logical_date, and that run is
        returned, since a retried POST can 409 on the run it just created. "replace"
        first deletes any run already at that logical_date, then posts.
        """
        logical_date = logical_date or datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        body: dict = {"logical_date": logical_date}
        if conf is not None:
            body["conf"] = conf
        if note:
            body["note"] = note

        if on_conflict == "replace":
            for run in self._runs_at(dag_id, logical_date):
                typer.echo(f"  (deleting existing run {run['dag_run_id']} at logical_date={logical_date})")
                self.request("DELETE", f"/api/v2/dags/{dag_id}/dagRuns/{run['dag_run_id']}").raise_for_status()

        resp = self.request("POST", f"/api/v2/dags/{dag_id}/dagRuns", json=body)
        if resp.status_code == 409:
            typer.echo(f"{dag_id} already triggered for logical_date={logical_date}; reusing that run")
            return self.run_for_logical_date(dag_id, logical_date)
        resp.raise_for_status()
        return resp.json()

    def get_run(self, dag_id: str, run_id: str) -> dict:
        return self._json("GET", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}")

    def _runs_at(self, dag_id: str, logical_date: str) -> list[dict]:
        """Runs of DAG_ID at LOGICAL_DATE. The API has no exact-match filter, so use an inclusive range."""
        params = {"logical_date_gte": logical_date, "logical_date_lte": logical_date}
        return self._json("GET", f"/api/v2/dags/{dag_id}/dagRuns", params=params)["dag_runs"]

    def run_for_logical_date(self, dag_id: str, logical_date: str) -> dict:
        """The one run of DAG_ID at LOGICAL_DATE."""
        runs = self._runs_at(dag_id, logical_date)
        if len(runs) != 1:
            raise RuntimeError(f"expected one {dag_id} run at {logical_date}, found {len(runs)}")
        return runs[0]

    def list_runs(
        self,
        states: Optional[list[str]] = None,
        dag_ids: Optional[list[str]] = None,
        since: Optional[str] = None,
        order_by: Optional[str] = None,
        limit: int = 100,
    ) -> list[dict]:
        """Runs across DAGs, filtered server-side by state, DAG and start date (ISO-8601)."""
        if dag_ids is not None:
            # The batch endpoint takes the DAG list in the body; "~" is the all-DAGs wildcard.
            body: dict = {"dag_ids": dag_ids, "page_limit": limit}
            if states:
                body["states"] = states
            if since:
                body["start_date_gte"] = since
            if order_by:
                body["order_by"] = order_by
            return self._json("POST", "/api/v2/dags/~/dagRuns/list", json=body).get("dag_runs", [])
        params: dict = {"limit": limit}
        if states:
            params["state"] = states
        if since:
            params["start_date_gte"] = since
        if order_by:
            params["order_by"] = order_by
        return self._json("GET", "/api/v2/dags/~/dagRuns", params=params)["dag_runs"]

    def failed_runs(self, since: str) -> list[dict]:
        """Failed runs of any DAG that started at or after SINCE (ISO-8601)."""
        return self.list_runs(states=["failed"], since=since)

    def set_run_state(self, dag_id: str, run_id: str, state: str) -> None:
        """Mark a run success/failed/queued, e.g. to stop it."""
        self._json("PATCH", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}", json={"state": state})

    def task_instances(self, dag_id: str, run_id: str, states: Optional[list[str]] = None) -> list[dict]:
        params: dict = {"limit": 100}
        if states:
            params["state"] = states
        return self._json("GET", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances", params=params)[
            "task_instances"
        ]

    def task_log_tail(self, dag_id: str, run_id: str, task_id: str, try_number: int, n: int = 15) -> list[str]:
        """The last error-ish lines of one task try's log, so failures can be debugged without the UI.

        Prefers the structured exception details, then lines mentioning
        error/traceback/exception, then the plain tail.
        """
        try:
            content = self._json(
                "GET", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{max(try_number, 1)}"
            ).get("content", [])
        except (requests.RequestException, ValueError):
            return ["(no log available)"]
        # The exception is in the `error_detail` field of the "Task failed with exception"
        # event, not in any event's text.
        details = []
        for e in content:
            if isinstance(e, dict):
                for detail in e.get("error_detail") or []:
                    details.append(f"{detail.get('exc_type', '?')}: {detail.get('exc_value', '?')}")
        if details:
            return details[-n:]
        events = [e.get("event", str(e)) if isinstance(e, dict) else str(e) for e in content]
        errors = [e for e in events if any(marker in e.lower() for marker in ("error", "traceback", "exception"))]
        return (errors or events)[-n:]

    def wait_terminal(
        self,
        dag_id: str,
        run_id: str,
        timeout_min: int = RUN_TERMINAL_TIMEOUT_MIN,
        interval_sec: int = RUN_TERMINAL_POLL_INTERVAL_SEC,
    ) -> bool:
        """Poll a run until it is success/failed; True on success. A timeout counts as failure."""
        deadline = time.monotonic() + timeout_min * 60
        while time.monotonic() < deadline:
            time.sleep(interval_sec)
            state = self.get_run(dag_id, run_id)["state"]
            typer.echo(f"  {dag_id} {run_id}: {state}")
            if state in TERMINAL_RUN_STATES:
                return state == "success"
        typer.echo(f"timed out after {timeout_min} min waiting for {dag_id} {run_id} to finish", err=True)
        return False

    def finished_task_count(self) -> int:
        """Number of task instances in a finished state, across all DAG runs."""
        params = {"limit": 1, "state": FINISHED_TASK_STATES}
        return self._json("GET", "/api/v2/dags/~/dagRuns/~/taskInstances", params=params)["total_entries"]

    def _slot_holders(self) -> str:
        """One line per task id currently running, with counts, for stall diagnostics."""
        params = {"limit": 500, "state": ["running"]}
        tis = self._json("GET", "/api/v2/dags/~/dagRuns/~/taskInstances", params=params)["task_instances"]
        counts: dict[str, int] = {}
        for ti in tis:
            key = f"{ti['dag_id']}.{ti['task_id']}"
            counts[key] = counts.get(key, 0) + 1
        return "; ".join(f"{k} x{v}" for k, v in sorted(counts.items())) or "(none running)"

    def wait_quiet(
        self,
        consumers_only: bool = False,
        exclude: Optional[str] = None,
        timeout_min: Optional[int] = QUIET_WINDOW_TIMEOUT_MIN,
        interval_sec: int = QUIET_WINDOW_POLL_INTERVAL_SEC,
        label: str = "quiet window",
        stall_timeout_min: Optional[int] = STALL_TIMEOUT_MIN,
    ) -> None:
        """Block until no runs are queued or running, then return.

        CONSUMERS_ONLY limits the check to pipeline DAGs (consumer_dags), and EXCLUDE
        drops one DAG from it. TIMEOUT_MIN=None waits forever; otherwise a timeout
        raises TimeoutError.
        """
        deadline = None if timeout_min is None else time.monotonic() + timeout_min * 60
        last_progress = time.monotonic()
        last_fingerprint: Optional[tuple] = None
        while True:
            dag_ids = None
            if consumers_only:
                dag_ids = [d for d in self.consumer_dags() if d != exclude]
            in_flight = [] if dag_ids == [] else self.list_runs(states=list(IN_FLIGHT_RUN_STATES), dag_ids=dag_ids)
            busy = sorted({r["dag_id"] for r in in_flight if r["dag_id"] != exclude})
            if not busy:
                typer.echo(f"{label}: nothing queued or running")
                return
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(f"DAGs still queued or running after {timeout_min} min: {busy}")
            if stall_timeout_min is not None:
                fingerprint = (self.finished_task_count(), tuple(sorted((r["dag_id"], r["dag_run_id"]) for r in in_flight)))
                if fingerprint != last_fingerprint:
                    last_fingerprint, last_progress = fingerprint, time.monotonic()
                elif time.monotonic() - last_progress >= stall_timeout_min * 60:
                    raise TimeoutError(
                        f"No task finished and no run changed in {stall_timeout_min} min; likely worker-slot "
                        f"starvation. Running tasks: {self._slot_holders()}"
                    )
            typer.echo(f"  [{label}] waiting {interval_sec}s; queued or running: {busy}")
            time.sleep(interval_sec)


@app.command()
def trigger(
    dag_id: str = typer.Argument(..., help="DAG to trigger."),
    conf: Optional[str] = typer.Option(None, help="JSON object passed as the run conf, e.g. '{\"dry_run\": false}'."),
    note: Optional[str] = typer.Option(None, help="Note attached to the triggered run."),
    register_gate: bool = typer.Option(
        False, "--register-gate", help="Wait for the DAG to register (404->200) before triggering; for new DAGs."
    ),
    unpause: bool = typer.Option(False, "--unpause", help="Unpause the DAG first (new DAGs are created paused)."),
    wait: bool = typer.Option(False, "--wait", help="Block until the run is terminal; exit nonzero if it failed."),
    quiet_window: bool = typer.Option(
        False, "--quiet-window", help="Before triggering, wait until no asset_consumer pipelines are queued/running."
    ),
):
    """Trigger a DAG over REST and optionally block on its result.

    This is what the deploy workflows run after a deploy: wait for the new code to
    be parsed, optionally wait for a quiet window, fire one run, and (with --wait)
    fail if the run fails. Targets DEPLOYMENT_URL / ASTRO_API_TOKEN, or local Airflow
    when they're unset.

    Examples:
        etl airflow trigger geomap --quiet-window --wait
        etl airflow trigger delphi_migrate --register-gate --unpause --quiet-window --wait --conf '{"dry_run": false}'
    """
    client = AirflowClient.from_env()
    conf_dict = json.loads(conf) if conf else {}
    try:
        if register_gate:
            client.wait_registered(dag_id)
        if unpause:
            client.unpause(dag_id)
        # Never trigger stale code: block until the deployed file is re-parsed.
        client.wait_parsed(dag_id)
        # The quiet window is checked last, to keep the gap before the trigger small.
        # It narrows the race with an externally triggered pipeline but doesn't close it.
        if quiet_window:
            client.wait_quiet(consumers_only=True, exclude=dag_id)
    except TimeoutError as e:
        typer.echo(f"Error: {e}; not triggering {dag_id}", err=True)
        raise typer.Exit(1)

    run = client.trigger(dag_id, conf_dict, note or f"etl airflow trigger by CD/CI ({dag_id})")
    run_id = run["dag_run_id"]
    typer.echo(f"triggered {dag_id} run {run_id!r}")
    if not wait:
        return
    typer.echo(f"polling {dag_id} {run_id} for completion...")
    if not client.wait_terminal(dag_id, run_id):
        typer.echo(f"Error: {dag_id} run {run_id} did not succeed", err=True)
        raise typer.Exit(1)
    typer.echo(f"{dag_id} run {run_id} succeeded")
