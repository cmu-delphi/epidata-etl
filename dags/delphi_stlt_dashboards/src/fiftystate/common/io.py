"""Parquet I/O via Polars."""

from pathlib import Path

import polars as pl


def read_parquet(path: Path | str) -> pl.DataFrame:
    return pl.read_parquet(path)


def write_parquet(
    df: pl.DataFrame,
    path: Path | str,
    *,
    compression: str = "zstd",
) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path, compression=compression)
    return path
