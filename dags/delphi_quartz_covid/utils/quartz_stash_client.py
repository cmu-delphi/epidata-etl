"""Helpers for watching the `quartz_default` connection's S3 bucket for new raw drops.

Quartz data arrives via a private feed (historically IMAP email, now S3 per
covidcast-indicators) handled entirely outside this repo -- some external
process deposits one CSV per day under
`{STASH_PREFIX}/{YYYY_MM_DD_HH_MM}/*.csv` in a separate "stash" bucket. These
helpers detect new drops and copy them into our own managed lake (via
`load_from_s3_to_s3`), after which everything downstream works exactly like
any other source's `S3FileMetadata`/versioning conventions.

Confirmed directly against the real bucket (2026-09-02): every folder since
2020-12-10 matches the `YYYY_MM_DD_HH_MM` shape above, but the bucket also
carries ~200 legacy `YYYY_MM_DD`-only folders from 2020-05-26 through
2020-12-09 (an initial bulk historical load, one CSV per folder but each
covering a multi-week *date range*, not a single day) plus a stray
`backdate/` folder with no date in its name at all. Neither shape is a
per-drop timestamp this pipeline understands, so `list_stash_drops` skips
them (see below) rather than crashing on them. Replaying the legacy range
files is a separate, unimplemented piece of work -- see
INDICATOR_ANALYSIS_SUMMARY.md.
"""

from __future__ import annotations

import pendulum
import structlog

import dags.delphi_quartz_covid.utils.constants as CONST
from dags.common.asset.utils.helper_functions import get_s3_latest_file_metadata
from dags.common.core.constants import TIMESTAMP_FORMAT

logger = structlog.get_logger("airflow.task")


def _parse_drop_folder(folder_name: str) -> pendulum.DateTime:
    """Parse a live per-drop folder name like "2026_08_14_11_43" into a UTC datetime.

    Raises ValueError on anything else (legacy date-only folders, `backdate/`,
    etc.) -- callers that walk every folder in the bucket (`list_stash_drops`)
    must filter first; this stays strict for callers (`build_lake_filename`,
    `find_new_stash_drop`) that only ever see already-validated folder names.
    """
    return pendulum.from_format(folder_name, "YYYY_MM_DD_HH_mm", tz="UTC")


def list_stash_drops(stash_aws_conn_id: str, stash_bucket: str, stash_prefix: str = CONST.STASH_PREFIX) -> list[str]:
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
            parsed.append((folder, _parse_drop_folder(folder)))
        except ValueError:
            skipped.append(folder)
    if skipped:
        logger.warning("Skipping stash folders that aren't live per-drop timestamps", skipped=skipped)

    return [folder for folder, _ts in sorted(parsed, key=lambda pair: pair[1])]


def get_stash_csv_key(
    stash_aws_conn_id: str, stash_bucket: str, drop_folder: str, stash_prefix: str = CONST.STASH_PREFIX
) -> str:
    """Return the single CSV key under one drop folder (raises if there isn't exactly one)."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    s3_hook = S3Hook(aws_conn_id=stash_aws_conn_id)
    full_prefix = f"{stash_prefix}/{drop_folder}"
    keys = s3_hook.list_keys(bucket_name=stash_bucket, prefix=full_prefix) or []
    csv_keys = [k for k in keys if k.endswith(".csv")]
    if len(csv_keys) != 1:
        raise ValueError(f"Expected exactly one CSV under {full_prefix!r}, found {csv_keys}")
    return csv_keys[0]


def build_lake_filename(drop_folder: str, pipeline_id: str = CONST.PIPELINE_ID) -> str:
    """The S3 key this drop gets re-homed to in our own managed lake.

    Embeds the drop's own timestamp (not copy time) into both the date folder
    and the filename suffix, so S3FileMetadata.from_s3_filename recovers the
    stash's own receipt time -- letting `find_new_stash_drop` compare "latest
    stash drop" directly against "latest drop we've already copied", and
    letting the pipeline use that receipt time as `report_ts_nominal`.
    """
    ts = _parse_drop_folder(drop_folder)
    return f"{pipeline_id}/{ts.format('YYYYMMDD')}/{CONST.LAKE_PREFIX}_{ts.format(TIMESTAMP_FORMAT)}.csv.gz"


def find_new_stash_drop(
    stash_aws_conn_id: str,
    stash_bucket: str,
    aws_conn_id: str,
    s3_bucket: str,
    pipeline_id: str = CONST.PIPELINE_ID,
    stash_prefix: str = CONST.STASH_PREFIX,
) -> str | None:
    """Return the newest stash drop folder not yet copied into our lake, or None."""
    drops = list_stash_drops(stash_aws_conn_id, stash_bucket, stash_prefix)
    if not drops:
        return None
    latest_drop = drops[-1]

    latest_lake_file = get_s3_latest_file_metadata(
        aws_conn_id, s3_bucket, pipeline_id, metadata_prefix=CONST.LAKE_PREFIX
    )
    if latest_lake_file is None:
        return latest_drop
    if _parse_drop_folder(latest_drop) > latest_lake_file.delphi_ts:
        return latest_drop
    return None
