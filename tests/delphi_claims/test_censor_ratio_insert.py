"""Real-postgres test for the fill_method labels in claims' censor_ratio_insert.sql."""

from datetime import date

import polars as pl

from tests.conftest import CONSTS, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "claims" / "censor_ratio_insert.sql"
SRC = f"claims_smoothed_src__{CONSTS.DEFAULT_DS_NODASH}"
LONG = f"claims_long_out__{CONSTS.DEFAULT_DS_NODASH}"

GEO_TYPES = ["county", "hrr", "msa", "hhs", "state", "census_region", "census_division", "nation"]


def test_native_geos_are_source_and_geomapped_geos_are_zero(pg_hook_delphi):
    pg_hook_delphi.write_polars_df_to_postgres(
        pl.DataFrame(
            {
                "geo_type": GEO_TYPES,
                "geo_value": ["x"] * len(GEO_TYPES),
                "time_value": [date(2025, 1, 10)] * len(GEO_TYPES),
                "denominator": [1000.0] * len(GEO_TYPES),
                "flu1": [10.0] * len(GEO_TYPES),
                "covid_like": [20.0] * len(GEO_TYPES),
                "flu_like": [5.0] * len(GEO_TYPES),
                "mixed": [3.0] * len(GEO_TYPES),
            }
        ),
        f"test_schema.{SRC}",
        schema_types={
            "geo_type": "text",
            "geo_value": "text",
            "time_value": "date",
            "denominator": "numeric",
            "flu1": "numeric",
            "covid_like": "numeric",
            "flu_like": "numeric",
            "mixed": "numeric",
        },
        mode="drop-create",
    )
    pg_hook_delphi.run(
        f"DROP TABLE IF EXISTS test_schema.{LONG};"
        f"CREATE TABLE test_schema.{LONG} (signal TEXT, geo_type TEXT, geo_value TEXT,"
        f" fill_method TEXT, time_value DATE, value DOUBLE PRECISION);"
    )
    try:
        run_sql_file(
            pg_hook_delphi,
            SQL,
            {
                "params": {
                    "pipeline_id": "test_schema",
                    "source_table": SRC,
                    "long_table": LONG,
                    "censor_threshold": 100,
                    "covid_includes_unknown_end_date": "2022-01-01",
                    "unknown_signal_start_date": "2022-01-01",
                    "indicator_source": "outpatient",
                }
            },
        )
        labels = (
            get_table_data(pg_hook_delphi, f"test_schema.{LONG}", "polars")
            .group_by("geo_type")
            .agg(pl.col("fill_method").unique())
        )
        assert dict(labels.iter_rows()) == {
            geo_type: ["source"] if geo_type in ("county", "hrr") else ["zero"] for geo_type in GEO_TYPES
        }
    finally:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{SRC}; DROP TABLE IF EXISTS test_schema.{LONG};")


def test_state_region_skips_the_denominator_threshold_but_not_zero(pg_hook_delphi):
    # Small denominators are censored everywhere except state_region, which still
    # drops a zero denominator because the ratios divide by it.
    rows = [("state", "ca", 50.0), ("state_region", "Rural North", 50.0), ("state_region", "Empty", 0.0)]
    pg_hook_delphi.write_polars_df_to_postgres(
        pl.DataFrame(
            {
                "geo_type": [r[0] for r in rows],
                "geo_value": [r[1] for r in rows],
                "time_value": [date(2025, 1, 10)] * len(rows),
                "denominator": [r[2] for r in rows],
                "flu1": [1.0] * len(rows),
                "covid_like": [1.0] * len(rows),
                "flu_like": [1.0] * len(rows),
                "mixed": [1.0] * len(rows),
            }
        ),
        f"test_schema.{SRC}",
        schema_types={
            "geo_type": "text",
            "geo_value": "text",
            "time_value": "date",
            "denominator": "numeric",
            "flu1": "numeric",
            "covid_like": "numeric",
            "flu_like": "numeric",
            "mixed": "numeric",
        },
        mode="drop-create",
    )
    pg_hook_delphi.run(
        f"DROP TABLE IF EXISTS test_schema.{LONG};"
        f"CREATE TABLE test_schema.{LONG} (signal TEXT, geo_type TEXT, geo_value TEXT,"
        f" fill_method TEXT, time_value DATE, value DOUBLE PRECISION);"
    )
    try:
        run_sql_file(
            pg_hook_delphi,
            SQL,
            {
                "params": {
                    "pipeline_id": "test_schema",
                    "source_table": SRC,
                    "long_table": LONG,
                    "censor_threshold": 100,
                    "covid_includes_unknown_end_date": "2022-01-01",
                    "unknown_signal_start_date": "2022-01-01",
                    "indicator_source": "outpatient",
                }
            },
        )
        kept = get_table_data(pg_hook_delphi, f"test_schema.{LONG}", "polars")
        assert set(kept["geo_value"].to_list()) == {"Rural North"}
    finally:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{SRC}; DROP TABLE IF EXISTS test_schema.{LONG};")
