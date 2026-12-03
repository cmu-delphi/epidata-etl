"""Canonical schema for the unified crosswalk parquet.

This module is the single source of truth for what a crosswalk parquet must
look like. The producer (`dags/common/pipeline/utils/crosswalk_build.py`)
finalizes its frame with `normalize_crosswalk` before writing; the loader
(`dags/delphi_geomap/crosswalk_loading.py`) validates the parquet footer
against the same schema before promoting it to a registered version.

Kept free of airflow imports so the build module can stay unit-testable in
isolation.

See https://github.com/cmu-delphi/epidata-etl/wiki/Geomapping-Documentation
for architecture details and instructions on adding new geographic types.
"""

from __future__ import annotations

import polars as pl

# Geo-code columns are TEXT so leading zeros (e.g. FIPS '06') survive and so
# downstream SQL can treat all identifiers uniformly. `population` is the only
# numeric column; intermediate columns like `weight` are not part of the
# published schema.
CROSSWALK_PARQUET_SCHEMA: dict[str, pl.DataType] = {
    "county": pl.String(),
    "zip": pl.String(),
    "state": pl.String(),
    "state_name": pl.String(),
    "state_num": pl.String(),
    "msa": pl.String(),
    "hrr": pl.String(),
    "hsa_dha": pl.String(),
    "hsa_nci": pl.String(),
    "hhs": pl.String(),
    "census_region": pl.String(),
    "census_division": pl.String(),
    # California Regional Public Health Office region (e.g. "Bay Area"); NULL
    # outside California. See geomap/state_regions.csv.
    "state_region": pl.String(),
    "nation": pl.String(),
    "county_name": pl.String(),
    "zip_name": pl.String(),
    "msa_name": pl.String(),
    "hsa_dha_name": pl.String(),
    "hsa_nci_name": pl.String(),
    "hrr_name": pl.String(),
    "census_region_name": pl.String(),
    "census_division_name": pl.String(),
    # VHA health care system facility catchment. Only the VHA-enrollee crosswalk
    # version populates these; census-population versions emit "" (-> NULL).
    "vha_catchment": pl.String(),
    "vha_catchment_name": pl.String(),
    "population": pl.Int64(),
}


# Upstream sources encode "missing" in many ways. Stripped of whitespace and
# lowercased before comparison.
CROSSWALK_SENTINELS: frozenset[str] = frozenset({"", "na", "n/a", "null", "none", "nan"})


def normalize_text_column(col: pl.Expr) -> pl.Expr:
    """Strip whitespace and coerce sentinel values to NULL on a String column."""
    stripped = col.str.strip_chars()
    return pl.when(stripped.str.to_lowercase().is_in(list(CROSSWALK_SENTINELS))).then(None).otherwise(stripped)


def normalize_crosswalk(df: pl.DataFrame) -> pl.DataFrame:
    """Conform a crosswalk frame to `CROSSWALK_PARQUET_SCHEMA`.

    Validates the column set, casts every text column to String and runs it
    through `normalize_text_column` (so `''`, `' '`, `'NA'`, etc. become NULL),
    then casts to the canonical dtypes and reorders columns. Producers call
    this immediately before `write_parquet`.
    """
    # Missing columns are a real bug; extras are usually intermediate scratch
    # columns from joins and get silently dropped by the .select below.
    missing = set(CROSSWALK_PARQUET_SCHEMA) - set(df.columns)
    if missing:
        raise ValueError(f"crosswalk is missing required columns: {sorted(missing)}")
    text_cols = [c for c, dt in CROSSWALK_PARQUET_SCHEMA.items() if dt == pl.String()]
    return (
        df.with_columns([normalize_text_column(pl.col(c).cast(pl.String)).alias(c) for c in text_cols])
        .select(list(CROSSWALK_PARQUET_SCHEMA))
        .cast(CROSSWALK_PARQUET_SCHEMA)  # type: ignore[arg-type]
    )
