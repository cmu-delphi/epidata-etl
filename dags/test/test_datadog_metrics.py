"""Manual test DAG for HTTP-based Datadog metrics utility behavior."""

import time
from datetime import date, timedelta

from airflow.sdk import dag, task
from pendulum import datetime

from dags.common.core.constants import TEST_DAGS_ENABLED
from dags.common.pipeline.utils import datadog_metrics as ddm


@dag(
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dev", "tests", "datadog"],
)
def test_datadog_metrics():
    pipeline_name = "test_datadog_metrics"

    @task
    def datadog_http_preflight():
        """Log non-secret HTTP configuration used for metric submission."""
        print(
            "Datadog HTTP preflight",
            {
                "dd_site": ddm.DD_SITE,
                "dd_api_key_configured": bool(ddm.DD_API_KEY),
                "global_tags": ddm.DD_GLOBAL_TAGS,
            },
        )

    @task
    def happy_path_metrics():
        # Emit all metric types once so manual runs confirm baseline behavior.
        ddm.report_freshness(
            pipeline_name=pipeline_name,
            latest_date=date.today() - timedelta(days=2),
            row_count=42,
            extra_tags=["case:happy_path"],
        )
        ddm.increment(
            metric="test_datadog_metrics.happy_path.completed",
            pipeline_name=pipeline_name,
            extra_tags=["case:happy_path"],
        )
        with ddm.timed(
            metric="test_datadog_metrics.happy_path.duration_seconds",
            pipeline_name=pipeline_name,
            extra_tags=["case:happy_path"],
        ):
            pass

    @task
    def emit_canary_metric(**context):
        """Emit run-scoped canary metrics for ingestion and timestamp verification."""
        run_id = context.get("run_id", "unknown")
        timestamp = int(time.time())
        tags = ["case:canary", f"run_id:{run_id}", f"emitted_at:{timestamp}"]

        ddm.increment(
            metric="test_datadog_metrics.canary.one_shot",
            pipeline_name=pipeline_name,
            extra_tags=tags,
            value=1,
        )
        # Mirrors the event time in the metric value for quick visual validation.
        ddm.gauge(
            metric="test_datadog_metrics.canary.timestamp_unix",
            value=timestamp,
            pipeline_name=pipeline_name,
            extra_tags=[*tags, "metric:timestamp_gauge"],
        )

        print(
            "Datadog canary emitted",
            {
                "metric": "delphi_etl.test_datadog_metrics.canary.one_shot",
                "timestamp_gauge_metric": "delphi_etl.test_datadog_metrics.canary.timestamp_unix",
                "timestamp_gauge_value": timestamp,
                "run_id": run_id,
                "tags": tags,
            },
        )

    @task
    def latest_date_none_case():
        # Empty loads should still report row_count without failing on lag_days.
        ddm.report_freshness(
            pipeline_name=pipeline_name,
            latest_date=None,
            row_count=0,
            extra_tags=["case:latest_date_none"],
        )

    @task
    def forced_http_failures_are_swallowed():
        # Override sender only in-task so this forced-failure case is isolated.
        def _failing_send_metric(*args, **kwargs):
            raise RuntimeError("forced HTTP metric send failure")

        original_sender = ddm.override_metric_sender_for_testing(_failing_send_metric)
        try:
            # These calls should log exceptions but not fail the task.
            ddm.report_freshness(
                pipeline_name=pipeline_name,
                latest_date=date.today(),
                row_count=10,
                extra_tags=["case:forced_failure"],
            )
            ddm.increment(
                metric="test_datadog_metrics.forced_failure.increment",
                pipeline_name=pipeline_name,
                extra_tags=["case:forced_failure"],
            )
            ddm.gauge(
                metric="test_datadog_metrics.forced_failure.gauge",
                value=123,
                pipeline_name=pipeline_name,
                extra_tags=["case:forced_failure"],
            )
            with ddm.timed(
                metric="test_datadog_metrics.forced_failure.duration_seconds",
                pipeline_name=pipeline_name,
                extra_tags=["case:forced_failure"],
            ):
                pass
        finally:
            # Always restore sender for subsequent tasks and DAG runs.
            ddm.override_metric_sender_for_testing(original_sender)

    preflight = datadog_http_preflight()
    canary = emit_canary_metric()
    happy = happy_path_metrics()
    latest_none = latest_date_none_case()
    forced_failures = forced_http_failures_are_swallowed()

    # Run deterministically so logs are easier to inspect during manual tests.
    preflight >> canary >> happy >> latest_none >> forced_failures


if TEST_DAGS_ENABLED:
    test_datadog_metrics()

if __name__ == "__main__":
    test_datadog_metrics().test()
