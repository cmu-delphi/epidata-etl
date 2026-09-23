"""Helpers for watching the `quartz_default` connection's S3 bucket for new raw drops.

Quartz data arrives via a private feed (historically IMAP email, now S3 per
covidcast-indicators) handled entirely outside this repo -- some external
process deposits one CSV per day under `{stash_prefix}/{YYYY_MM_DD_HH_MM}/*.csv`
in a separate "stash" bucket, one `stash_prefix` per assay (see
`constants.SOURCES` -- `quartz-sars` for covid, `quartz-flu` for flu; both
under the same bucket/connection). These helpers detect new drops and copy
them into our own managed lake (via `load_from_s3_to_s3`), after which
everything downstream works exactly like any other source's
`S3FileMetadata`/versioning conventions.

Confirmed directly against the real bucket (2026-09-02): every folder since
2020-12-10, for both assays, matches the `YYYY_MM_DD_HH_MM` shape above, but
each also carries ~200 legacy `YYYY_MM_DD`-only folders from its own 2020
bulk historical load (one CSV per folder but each covering a multi-week
*date range*, not a single day) plus a stray `backdate/` folder with no date
in its name at all. Neither shape is a per-drop timestamp this pipeline
understands, so `list_stash_drops` skips them (see below) rather than
crashing on them. Replaying the legacy range files is a separate,
unimplemented piece of work -- see INDICATOR_ANALYSIS_SUMMARY.md.
"""

from __future__ import annotations

import pendulum
import structlog

import dags.delphi_quartz.utils.constants as CONST
from dags.common.asset.utils.helper_functions import get_s3_latest_file_metadata
from dags.common.core.constants import TIMESTAMP_FORMAT

logger = structlog.get_logger("airflow.task")


def parse_drop_folder(folder_name: str) -> pendulum.DateTime:
    """Parse a live per-drop folder name like "2026_08_14_11_43" into a UTC datetime.

    Raises ValueError on anything else (legacy date-only folders, `backdate/`,
    etc.) -- callers that walk every folder in the bucket (`list_stash_drops`)
    must filter first; this stays strict for callers (`build_lake_filename`,
    `find_next_stash_drop`) that only ever see already-validated folder names.

    Public (not `_`-prefixed) because quartz_backfill_asset.py's
    get_drops_in_range uses it too, to filter stash drops against the
    backfill's own start_date/end_date range.
    """
    return pendulum.from_format(folder_name, "YYYY_MM_DD_HH_mm", tz="UTC")


def list_stash_drops(stash_aws_conn_id: str, stash_bucket: str, stash_prefix: str) -> list[str]:
    """Return every live-format drop-folder name under `{stash_prefix}/`, sorted chronologically.

    Folders that aren't a live per-drop timestamp (legacy date-only folders,
    `backdate/`, or anything else unexpected) are skipped with a logged
    warning rather than raising -- see the module docstring.
    """
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    s3_hook = S3Hook(aws_conn_id=stash_aws_conn_id)
    prefixes = s3_hook.list_prefixes(bucket_name=stash_bucket, prefix=f"{stash_prefix}/", delimiter="/") or []
    folders = [p.rstrip("/").rsplit("/", 1)[-1] for p in prefixes]

    parsed = []
    skipped = []
    for folder in folders:
        try:
            parsed.append((folder, parse_drop_folder(folder)))
        except ValueError:
            skipped.append(folder)
    if skipped:
        logger.warning("Skipping stash folders that aren't live per-drop timestamps", skipped=skipped)

    return [folder for folder, _ts in sorted(parsed, key=lambda pair: pair[1])]


def get_stash_csv_key(stash_aws_conn_id: str, stash_bucket: str, drop_folder: str, stash_prefix: str) -> str:
    """Return the single CSV key under one drop folder (raises if there isn't exactly one)."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    s3_hook = S3Hook(aws_conn_id=stash_aws_conn_id)
    full_prefix = f"{stash_prefix}/{drop_folder}"
    keys = s3_hook.list_keys(bucket_name=stash_bucket, prefix=full_prefix) or []
    csv_keys = [k for k in keys if k.endswith(".csv")]
    if len(csv_keys) != 1:
        raise ValueError(f"Expected exactly one CSV under {full_prefix!r}, found {csv_keys}")
    return csv_keys[0]


def stash_csv_has_records(stash_aws_conn_id: str, stash_bucket: str, source_key: str, peek_bytes: int = 8192) -> bool:
    """False when a stash CSV carries only its header row (no test records).

    Emitting one stalls a backfill for 24h: the pipeline fails upstream of
    versioning, so `dequeue_run` never clears its `run_queue` entry and
    `wait_for_queue_ordering` blocks every later-dated run. Callers still copy
    the drop to the lake (the watermark has to advance), just don't emit it.
    """
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    s3_hook = S3Hook(aws_conn_id=stash_aws_conn_id)
    s3_object = s3_hook.get_key(source_key, stash_bucket)
    head = s3_object.get(Range=f"bytes=0-{peek_bytes - 1}")["Body"].read()
    # utf-8-sig: these exports carry a BOM.
    _header, _newline, rest = head.decode("utf-8-sig", errors="replace").partition("\n")
    return bool(rest.strip())


def build_lake_filename(drop_folder: str, lake_prefix: str, pipeline_id: str = CONST.PIPELINE_ID) -> str:
    """The S3 key this drop gets re-homed to in our own managed lake.

    Embeds the drop's own timestamp (not copy time) into both the date folder
    and the filename suffix, so S3FileMetadata.from_s3_filename recovers the
    stash's own receipt time -- letting `find_next_stash_drop` compare "latest
    stash drop" directly against "latest drop we've already copied", and
    letting the pipeline use that receipt time as `report_ts_nominal`.

    `lake_prefix` (e.g. "covid"/"flu") is the filename token that lets the
    shared `quartz` pipeline DAG tell assays apart once both land under the
    same `pipeline_id` lake prefix -- see constants.SOURCES.
    """
    ts = parse_drop_folder(drop_folder)
    return f"{pipeline_id}/{ts.format('YYYYMMDD')}/{lake_prefix}_{ts.format(TIMESTAMP_FORMAT)}.csv.gz"


def find_next_stash_drop(
    stash_aws_conn_id: str,
    stash_bucket: str,
    aws_conn_id: str,
    s3_bucket: str,
    lake_prefix: str,
    stash_prefix: str,
    pipeline_id: str = CONST.PIPELINE_ID,
) -> str | None:
    """Return the oldest stash drop folder not yet copied into our lake, or None.

    Walks drops in chronological order (list_stash_drops already sorts them)
    and returns the first one past what's already copied -- NOT the newest
    drop in the stash. If polling ever misses a cycle (an outage, a paused
    DAG) and multiple new drops pile up, this lets successive runs catch up
    one drop at a time instead of jumping straight to the newest and
    silently skipping everything in between: smoothing depends on strict
    day-by-day arrival (see INDICATOR_ANALYSIS_SUMMARY.md), so a skipped day
    here is a permanent gap, not just a delay -- there's no later re-fetch
    that would ever surface it again.

    On a brand-new install (nothing copied into the lake yet), start from
    the newest available drop instead of the oldest -- live-format drops go
    back to 2020-12-10 (see module docstring), and catching up on years of
    history is the backfill DAG's job, not this one's.
    """
    drops = list_stash_drops(stash_aws_conn_id, stash_bucket, stash_prefix)
    if not drops:
        return None

    latest_lake_file = get_s3_latest_file_metadata(aws_conn_id, s3_bucket, pipeline_id, metadata_prefix=lake_prefix)
    if latest_lake_file is None:
        return drops[-1]

    for drop in drops:
        if parse_drop_folder(drop) > latest_lake_file.delphi_ts:
            return drop
    return None
