"""The backfill's map index template must render for both kinds of entry.

Airflow renders map_index_template with StrictUndefined. A regular backfill
entry has no chunk_start; only history-load chunks carry one. A template that
reads the key directly fails every regular backfill after the task body ran,
which leaves a run_queue row behind without an asset event.
"""

import jinja2
import pytest

from dags.delphi_nickel.nickel_backfill_asset import nickel_backfill_dag

REGULAR_ENTRY = {"filename": "nickel/20261016/pull_data_20261023T135100.parquet", "source_date": "20261016"}
CHUNK_ENTRY = {
    "filename": "nickel/20261022/pull_data_20261022T000000.parquet",
    "source_date": "20261022",
    "chunk_start": "20260725",
    "chunk_end": "20261022",
}


def map_index_template() -> str:
    task = nickel_backfill_dag().task_dict["create_asset_events"]
    return getattr(task, "map_index_template", None) or task.partial_kwargs["map_index_template"]


@pytest.mark.parametrize(
    "file_dict, expected",
    [
        (REGULAR_ENTRY, "nickel/20261016/pull_data_20261023T135100.parquet "),
        (CHUNK_ENTRY, "nickel/20261022/pull_data_20261022T000000.parquet 20260725"),
    ],
    ids=["regular", "history-chunk"],
)
def test_map_index_renders_with_strict_undefined(file_dict, expected):
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    assert env.from_string(map_index_template()).render(file_dict=file_dict) == expected
