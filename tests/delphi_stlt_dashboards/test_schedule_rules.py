"""The scheduling rules of docs/STLT_LOCAL_SCHEDULE.md: every pipeline has a schedule and a cost row."""

import re
from pathlib import Path

from fiftystate.common.pipeline import Pipeline
from fiftystate.registry import discover_pipelines

DOC = Path(__file__).resolve().parents[2] / "docs" / "STLT_LOCAL_SCHEDULE.md"
SCHEDULES = {"change_check", "daily"}


def _pipelines() -> list[Pipeline]:
    return [pipeline for pipeline in discover_pipelines() if not pipeline.skip_by_default]


def test_every_pipeline_declares_a_schedule_that_matches_its_change_check():
    for pipeline in _pipelines():
        assert pipeline.schedule in SCHEDULES, f"{pipeline.pipeline_id}: set `schedule` to one of {sorted(SCHEDULES)}"
        has_check = type(pipeline).change_token is not Pipeline.change_token
        assert has_check == (pipeline.schedule == "change_check"), (
            f"{pipeline.pipeline_id}: schedule is {pipeline.schedule!r} but change_token is "
            f"{'implemented' if has_check else 'not implemented'}"
        )


def test_every_pipeline_has_its_cost_row_in_the_schedule_document():
    rows = dict(re.findall(r"^\| `([a-z]{2}/[a-z0-9_]+)` \| (\w+) \|", DOC.read_text(), flags=re.MULTILINE))
    pipelines = {pipeline.pipeline_id: pipeline.schedule for pipeline in _pipelines()}
    assert rows == pipelines, (
        "docs/STLT_LOCAL_SCHEDULE.md, 'Every source', must have one row per pipeline with its schedule. "
        f"Missing or wrong: {sorted(set(pipelines.items()) ^ set(rows.items()))}"
    )
