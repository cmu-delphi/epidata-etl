"""Copy the pipelines' on-disk state between worker scratch space and S3.

Workers are ephemeral, so state a run needs (validation history, dedup
baselines) is pulled from S3 first and everything the run wrote is pushed back
after it. Layout in S3 mirrors the local `data/` tree under STATE_PREFIX.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

log = logging.getLogger(__name__)

STATE_PREFIX = "stlt_dashboards/data"
# Layers a run writes; staging and golden are not part of a scheduled run.
PUSH_LAYERS = ("raw", "processed", "canonical", "validation")
BASELINE_NAME = "_last_success.sha256"


def pull_state(hook: S3Hook, bucket: str, data_dir: Path) -> int:
    """Download validation history and dedup baselines. Returns the file count."""
    keys = hook.list_keys(bucket_name=bucket, prefix=f"{STATE_PREFIX}/validation/") or []
    raw_keys = hook.list_keys(bucket_name=bucket, prefix=f"{STATE_PREFIX}/raw/") or []
    keys += [k for k in raw_keys if k.endswith(f"/{BASELINE_NAME}")]
    for key in keys:
        dest = data_dir / key.removeprefix(f"{STATE_PREFIX}/")
        dest.parent.mkdir(parents=True, exist_ok=True)
        hook.get_key(key, bucket_name=bucket).download_file(str(dest))
    log.info("pulled %d state files from s3://%s/%s", len(keys), bucket, STATE_PREFIX)
    return len(keys)


def push_state(hook: S3Hook, bucket: str, data_dir: Path) -> int:
    """Upload everything the run wrote under the pushed layers. Returns the file count."""
    count = 0
    for layer in PUSH_LAYERS:
        for path in sorted((data_dir / layer).rglob("*")):
            if path.is_file():
                key = f"{STATE_PREFIX}/{path.relative_to(data_dir).as_posix()}"
                hook.load_file(str(path), key=key, bucket_name=bucket, replace=True)
                count += 1
    log.info("pushed %d files to s3://%s/%s", count, bucket, STATE_PREFIX)
    return count
