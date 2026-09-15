"""Retry policy for HTTP calls to upstream data sources.

Three layers: `request` retries transient errors in-process for about a minute;
sensors catch what survives and return `PokeReturnValue(is_done=False)`; other
tasks wrap the call in `fail_fast_unless_transient` and take `TASK_RETRY_ARGS`
so Airflow retries transient errors and fails immediately on anything else.
"""

import logging
from contextlib import contextmanager

import pendulum
import requests
import structlog
import tenacity
from airflow.sdk.exceptions import AirflowFailException

from dags.common.core.constants import USER_AGENT


def is_transient_http_error(e: requests.exceptions.RequestException) -> bool:
    """True for network errors and 5xx/429 responses, which callers should retry rather than fail on."""
    if isinstance(
        e, (requests.exceptions.ConnectionError, requests.exceptions.Timeout, requests.exceptions.ChunkedEncodingError)
    ):
        return True
    if isinstance(e, requests.exceptions.HTTPError) and e.response is not None:
        if e.response.status_code >= 500 or e.response.status_code == 429:
            return True
        # GitHub signals rate limiting as 403 with an exhausted quota header.
        return e.response.status_code == 403 and e.response.headers.get("x-ratelimit-remaining") == "0"
    return False


# Airflow task retry settings for tasks whose main failure mode is an upstream HTTP source.
TASK_RETRY_ARGS = dict(
    retries=10,
    retry_delay=pendulum.duration(seconds=10),
    retry_exponential_backoff=True,
    max_retry_delay=pendulum.duration(minutes=30),
)


@contextmanager
def fail_fast_unless_transient(what: str):
    """Transient errors propagate to Airflow task retries; anything else fails the task immediately."""
    try:
        yield
    except requests.exceptions.RequestException as e:
        if is_transient_http_error(e):
            raise
        raise AirflowFailException(f"{what}: {e}") from e


# In-process retries for about a minute; callers then fall back to the poke interval or task retries.
@tenacity.retry(
    retry=tenacity.retry_if_exception(is_transient_http_error),
    wait=tenacity.wait_exponential(multiplier=2),
    stop=tenacity.stop_after_delay(60),
    reraise=True,
    before_sleep=tenacity.before_sleep_log(structlog.get_logger("http_retry"), logging.WARNING),
)
def request(method: str, url: str, *, timeout: int = 60, **kwargs) -> requests.Response:
    """requests.request with the Delphi user agent, a timeout, and retries on transient errors; non-2xx raises."""
    headers = {"User-Agent": USER_AGENT, **kwargs.pop("headers", {})}
    resp = requests.request(method, url, headers=headers, timeout=timeout, **kwargs)
    # A stream=True response holds its socket until closed; don't keep it open across the retry backoff.
    try:
        resp.raise_for_status()
    except requests.HTTPError:
        resp.close()
        raise
    return resp
