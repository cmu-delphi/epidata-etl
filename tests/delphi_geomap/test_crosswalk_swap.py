"""Real-postgres test: reloading a crosswalk version replaces it without dropping the old one early."""

from datetime import datetime, timezone

import polars as pl

from dags.delphi_geomap.crosswalk_loading import (
    build_crosswalk_aggregates,
    init_crosswalk_schema,
    insert_crosswalk_version,
)

SCHEMA = {"county": "text", "state": "text", "population": "bigint"}


def _stage_and_swap(pg_hook, population: int, etag: str):
    staging = "test_schema.crosswalk_raw_20300101"
    pg_hook.write_polars_df_to_postgres(
        pl.DataFrame({"county": ["01001"], "state": ["al"], "population": [population]}),
        staging,
        schema_types=SCHEMA,
        mode="create",
    )
    build_crosswalk_aggregates(pg_hook, staging, ["county", "state"])
    insert_crosswalk_version(
        pg_hook=pg_hook,
        schema_name="test_schema",
        version_id="20300101",
        source_file="geomap/geomapper_crosswalk_20300101.parquet",
        source_file_etag=etag,
        load_table_name=staging,
        created_timestamp=datetime(2030, 1, 1, tzinfo=timezone.utc),
        table_schema=SCHEMA,
    )


def test_reload_replaces_version_and_keeps_other_versions(pg_hook_delphi):
    init_crosswalk_schema(pg_hook_delphi, "test_schema")
    try:
        pg_hook_delphi.run("CREATE TABLE test_schema.crosswalk_keepme AS SELECT 1 AS x")
        _stage_and_swap(pg_hook_delphi, population=10, etag="a")

        # A second init (the start of the next DAG run) must not drop a loaded version.
        init_crosswalk_schema(pg_hook_delphi, "test_schema")
        assert pg_hook_delphi.get_first("SELECT population FROM test_schema.crosswalk_20300101")[0] == 10
        assert pg_hook_delphi.get_first("SELECT count(*) FROM test_schema.crosswalk_keepme")[0] == 1

        _stage_and_swap(pg_hook_delphi, population=99, etag="b")
        assert pg_hook_delphi.get_first("SELECT population FROM test_schema.crosswalk_20300101")[0] == 99
        assert pg_hook_delphi.get_first("SELECT pop FROM test_schema.crosswalk_20300101_geo_pop WHERE geo_type='state'")[0] == 99
        assert pg_hook_delphi.get_records("SELECT version_id, source_file_etag FROM test_schema.crosswalk_versions") == [
            ("20300101", "b")
        ]
    finally:
        for t in ("crosswalk_20300101_pairs", "crosswalk_20300101_geo_pop", "crosswalk_20300101", "crosswalk_keepme", "crosswalk_versions"):
            pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{t}")
