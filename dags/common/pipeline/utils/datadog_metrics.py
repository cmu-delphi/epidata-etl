"""Shared DogStatsD helpers for cross-pipeline observability (freshness, volume, timing).

Uses the DogStatsD (UDP) path rather than the Datadog HTTP API: metrics are fired
at a local agent (`DD_AGENT_HOST`:`DD_DOGSTATSD_PORT`, default `localhost:8125`),
which is how the Datadog Agent sidecar collects custom application metrics on
Astro. This needs no API key in the DAG and no log forwarding/parsing -- the
Agent aggregates and ships to Datadog.

UDP sends are fire-and-forget: with no Agent listening, `_statsd.gauge(...)`
does not raise (the packet is just dropped), so these helpers are safe to call
unconditionally in every environment, including local dev and tests. The
`try/except` around each call is defense against everything else that isn't
"no listener" -- e.g. a bad `DD_AGENT_HOST` failing DNS resolution -- so a
Datadog/network hiccup can degrade to "metric missing" and never fail a
pipeline run.

Add new metrics here (not inline in a DAG) once more than one pipeline wants
the same one -- same rationale as `dp_noise.py` centralizing noise logic
shared by sleepcycle and nickel.
"""

import datetime
import os

import structlog
from datadog import DogStatsd

logger = structlog.get_logger("airflow.task")

DD_AGENT_HOST = os.getenv("DD_AGENT_HOST", "localhost")
DD_DOGSTATSD_PORT = int(os.getenv("DD_DOGSTATSD_PORT", "8125"))

# One client, module-level: DogStatsd instances hold a UDP socket, no benefit
# to re-creating them per call.
_statsd = DogStatsd(host=DD_AGENT_HOST, port=DD_DOGSTATSD_PORT, namespace="delphi_etl")


def _pipeline_tags(pipeline_name: str, extra_tags: list[str] | None = None) -> list[str]:
    return [f"pipeline:{pipeline_name}", *(extra_tags or [])]


def report_freshness(
    pipeline_name: str,
    latest_date: datetime.date | None,
    row_count: int,
    extra_tags: list[str] | None = None,
) -> None:
    """Report data freshness (lag in days behind today) and row volume to Datadog.

    Call this once a pipeline run has finished loading data, with the max data
    date and row count actually landed *by this run* (not a running total) --
    that's what makes `data_freshness.lag_days` catch "succeeded but stale"
    runs: a DAG can go green while the underlying source stops updating, and
    lag_days is the metric that keeps climbing when that happens.

    `latest_date` may be `None` (e.g. an empty load) -- lag_days is skipped in
    that case, but row_count (0) still reports, so a Datadog monitor on
    row_count == 0 can catch it.
    """
    tags = _pipeline_tags(pipeline_name, extra_tags)
    try:
        if latest_date is None:
            logger.warning(
                "report_freshness: no latest_date available, skipping lag_days gauge",
                pipeline=pipeline_name,
                row_count=row_count,
            )
        else:
            lag_days = (datetime.date.today() - latest_date).days
            _statsd.gauge("data_freshness.lag_days", lag_days, tags=tags)
            logger.info(
                "reported data freshness",
                pipeline=pipeline_name,
                lag_days=lag_days,
                latest_date=str(latest_date),
                row_count=row_count,
            )
        _statsd.gauge("data_freshness.row_count", row_count, tags=tags)
    except Exception:
        # Observability must never fail the pipeline it's observing.
        logger.exception("failed to report freshness metrics to datadog", pipeline=pipeline_name)


def increment(metric: str, pipeline_name: str, extra_tags: list[str] | None = None, value: int = 1) -> None:
    """Increment a counter metric, tagged by pipeline. E.g. run completions."""
    try:
        _statsd.increment(metric, value, tags=_pipeline_tags(pipeline_name, extra_tags))
    except Exception:
        logger.exception("failed to report counter metric to datadog", metric=metric, pipeline=pipeline_name)


def timed(metric: str, pipeline_name: str, extra_tags: list[str] | None = None):
    """Context manager/decorator that reports a task's wall-clock duration.

    Usage: `with timed("pophive.geomapping.duration_seconds", CONST.PIPELINE_ID):`
    Swallows its own errors the same way as the other helpers above: if the
    underlying `_statsd.timed()` setup fails, this degrades to a no-op
    context manager rather than raising through the caller's `with` block.
    """
    try:
        return _statsd.timed(metric, tags=_pipeline_tags(pipeline_name, extra_tags))
    except Exception:
        logger.exception("failed to set up datadog timing context", metric=metric, pipeline=pipeline_name)
        return _NullTimer()


class _NullTimer:
    """No-op fallback so `with timed(...):` is always safe to use."""

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False
