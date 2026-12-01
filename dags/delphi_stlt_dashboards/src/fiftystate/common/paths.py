"""Filesystem layout for local parquet datasets."""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]
# FIFTYSTATE_DATA_DIR moves data off the code tree (e.g. to worker scratch space).
DATA_ROOT = Path(os.environ.get("FIFTYSTATE_DATA_DIR", PROJECT_ROOT / "data"))
PROJECTS_ROOT = PROJECT_ROOT / "projects"

RAW_DIR = DATA_ROOT / "raw"
STAGING_DIR = DATA_ROOT / "staging"
PROCESSED_DIR = DATA_ROOT / "processed"
#: Canonical long-schema output (fiftystate.common.schema). Distinct layer from
#: `processed` because processed keeps each source's own shape — canonical is
#: the cross-source contract and is the only layer safe to union.
CANONICAL_DIR = DATA_ROOT / "canonical"


def ensure_data_dirs() -> None:
    for directory in (RAW_DIR, STAGING_DIR, PROCESSED_DIR, CANONICAL_DIR):
        directory.mkdir(parents=True, exist_ok=True)


def pipeline_output_dir(state: str, source: str, layer: str = "processed") -> Path:
    """Partitioned output: data/{layer}/{state}/{source}/."""
    base = {"raw": RAW_DIR, "staging": STAGING_DIR, "processed": PROCESSED_DIR, "canonical": CANONICAL_DIR}[layer]
    path = base / state.lower() / source.lower()
    path.mkdir(parents=True, exist_ok=True)
    return path


def parquet_path(
    state: str,
    source: str,
    *,
    layer: str = "processed",
    name: str = "data",
    as_of: str | None = None,
) -> Path:
    """Build a parquet file path, optionally keyed by as_of (YYYY-MM-DD)."""
    directory = pipeline_output_dir(state, source, layer=layer)
    suffix = f"_{as_of}" if as_of else ""
    return directory / f"{name}{suffix}.parquet"
