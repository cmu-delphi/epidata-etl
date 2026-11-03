"""Shared Datadog HTTP metric helpers for cross-pipeline observability.

These helpers submit custom metrics directly to Datadog's metrics API.

https://docs.datadoghq.com/api/latest/metrics/

Observability must remain non-blocking for data pipelines: all metric
submissions are best-effort and degrade to logs on errors. Global tags may be
provided via DD_CUSTOM_METRIC_TAGS or AIRFLOW__METRICS__STATSD_DATADOG_TAGS.
"""

import datetime
import os
import time
from collections.abc import Callable

import structlog
from datadog import api, initialize

logger = structlog.get_logger("airflow.task")

DD_SITE = os.getenv("DD_SITE", "datadoghq.com")
DD_API_KEY = os.getenv("DD_API_KEY") or os.getenv("DATADOG_API_KEY")
DD_NAMESPACE = "delphi_etl"
DD_GLOBAL_TAGS_ENV = os.getenv("DD_CUSTOM_METRIC_TAGS") or os.getenv("AIRFLOW__METRICS__STATSD_DATADOG_TAGS", "")
_missing_api_key_warned = False

if DD_API_KEY:
    initialize(api_key=DD_API_KEY, api_host=f"https://api.{DD_SITE}")


def _parse_tags(tag_csv: str) -> list[str]:
    return [tag.strip() for tag in tag_csv.split(",") if tag.strip()]


DD_GLOBAL_TAGS = _parse_tags(DD_GLOBAL_TAGS_ENV)


def _full_metric_name(metric: str) -> str:
    return metric if metric.startswith(f"{DD_NAMESPACE}.") else f"{DD_NAMESPACE}.{metric}"


def _send_metric(metric: str, value: float, metric_type: str, tags: list[str] | None = None) -> None:
    global _missing_api_key_warned

    if not DD_API_KEY:
        if not _missing_api_key_warned:
            logger.warning("datadog api key not configured; skipping metrics", dd_site=DD_SITE)
            _missing_api_key_warned = True
        return

    response = api.Metric.send(
        metric=_full_metric_name(metric),
        points=[(int(time.time()), float(value))],
        type=metric_type,
        tags=tags,
    )

    if isinstance(response, dict):
        status = response.get("status")
        errors = response.get("errors")
        if status and status != "ok":
            logger.warning(
                "datadog metric send returned non-ok status",
                metric=_full_metric_name(metric),
                status=status,
                dd_site=DD_SITE,
            )
        if errors:
            logger.warning(
                "datadog metric send returned errors",
                metric=_full_metric_name(metric),
                errors=errors,
                dd_site=DD_SITE,
            )


MetricSender = Callable[[str, float, str, list[str] | None], None]
_metric_sender: MetricSender = _send_metric


def override_metric_sender_for_testing(sender: MetricSender | None) -> MetricSender:
    """Test-only hook to swap sender; pass None to restore the default sender."""
    global _metric_sender
    previous_sender = _metric_sender
    _metric_sender = _send_metric if sender is None else sender
    return previous_sender


def _pipeline_tags(pipeline_name: str, extra_tags: list[str] | None = None) -> list[str]:
    combined = [f"pipeline:{pipeline_name}", *DD_GLOBAL_TAGS, *(extra_tags or [])]
    # Preserve first occurrence order while dropping duplicates.
    return list(dict.fromkeys(combined))


def report_freshness(
    pipeline_name: str,
    latest_date: datetime.date | None,
    row_count: int,
    extra_tags: list[str] | None = None,
) -> None:
    """Report data freshness (lag in days behind today) and row volume to Datadog.

    Call this once a pipeline run has finished loading data, with the max data
    date and row count actually landed *by this run* (not a running total).
    Versioning ingest calls this for every pipeline (see
    `report_source_freshness` in task_groups/versioning.py).

    Pipelines run only when their source publishes, so a high lag_days means
    the source published late data. A source that stops publishing sends no
    points at all, so a monitor must also alert on missing data.

    `latest_date` may be `None` (e.g. an empty load) -- lag_days is skipped in
    that case, but row_count (0) still reports, so a Datadog monitor on
    row_count == 0 can catch it.
    """
    tags = _pipeline_tags(pipeline_name, extra_tags)
    try:
        # Sent first, so a lag_days failure does not also drop row_count.
        _metric_sender("data_freshness.row_count", row_count, "gauge", tags)
        if latest_date is None:
            logger.warning(
                "report_freshness: no latest_date available, skipping lag_days gauge",
                pipeline=pipeline_name,
                row_count=row_count,
            )
        else:
            lag_days = (datetime.date.today() - latest_date).days
            _metric_sender("data_freshness.lag_days", lag_days, "gauge", tags)
            logger.info(
                "reported data freshness",
                pipeline=pipeline_name,
                lag_days=lag_days,
                latest_date=str(latest_date),
                row_count=row_count,
            )
    except Exception:
        # Observability must never fail the pipeline it's observing.
        logger.exception(
            "failed to report freshness metrics to datadog",
            pipeline=pipeline_name,
            dd_site=DD_SITE,
        )


def increment(metric: str, pipeline_name: str, extra_tags: list[str] | None = None, value: int = 1) -> None:
    """Increment a counter metric, tagged by pipeline. E.g. run completions."""
    try:
        _metric_sender(metric, value, "count", _pipeline_tags(pipeline_name, extra_tags))
    except Exception:
        logger.exception(
            "failed to report counter metric to datadog",
            metric=metric,
            pipeline=pipeline_name,
            dd_site=DD_SITE,
        )


def gauge(metric: str, value: float, pipeline_name: str, extra_tags: list[str] | None = None) -> None:
    """Report a gauge metric, tagged by pipeline."""
    try:
        _metric_sender(metric, value, "gauge", _pipeline_tags(pipeline_name, extra_tags))
    except Exception:
        logger.exception(
            "failed to report gauge metric to datadog",
            metric=metric,
            pipeline=pipeline_name,
            dd_site=DD_SITE,
        )


def timed(metric: str, pipeline_name: str, extra_tags: list[str] | None = None):
    """Context manager that reports a task's wall-clock duration in seconds.

    Usage: `with timed("pophive.geomapping.duration_seconds", CONST.PIPELINE_ID):`
    Swallows its own errors the same way as the other helpers above.
    """
    return _TimedReporter(metric=metric, pipeline_name=pipeline_name, tags=_pipeline_tags(pipeline_name, extra_tags))


class _TimedReporter:
    """Measure duration and submit it as a gauge metric in seconds."""

    def __init__(self, metric: str, pipeline_name: str, tags: list[str]):
        self._metric = metric
        self._pipeline_name = pipeline_name
        self._tags = tags
        self._start: float | None = None

    def __enter__(self):
        self._start = time.monotonic()
        return self

    def __exit__(self, *exc_info):
        if self._start is None:
            return False
        elapsed_seconds = time.monotonic() - self._start
        try:
            _metric_sender(self._metric, elapsed_seconds, "gauge", self._tags)
        except Exception:
            logger.exception(
                "failed to report timing metric to datadog",
                metric=self._metric,
                pipeline=self._pipeline_name,
                dd_site=DD_SITE,
            )
        return False
