"""Discover and load pipeline instances from projects/{state}/{source}/."""

from __future__ import annotations

import importlib
import logging
import sys
from dataclasses import dataclass
from pathlib import Path

from fiftystate.common.paths import PROJECT_ROOT, PROJECTS_ROOT
from fiftystate.common.pipeline import Pipeline

logger = logging.getLogger("fiftystate.registry")


@dataclass(frozen=True)
class PipelineRef:
    state: str
    source: str
    module_path: Path

    @property
    def pipeline_id(self) -> str:
        return f"{self.state}/{self.source}"


def _discover_module_paths() -> list[PipelineRef]:
    refs: list[PipelineRef] = []
    if not PROJECTS_ROOT.is_dir():
        return refs

    for state_dir in sorted(PROJECTS_ROOT.iterdir()):
        if not state_dir.is_dir() or state_dir.name.startswith("_"):
            continue
        for source_dir in sorted(state_dir.iterdir()):
            if not source_dir.is_dir() or source_dir.name.startswith("_"):
                continue
            pipeline_file = source_dir / "pipeline.py"
            if pipeline_file.is_file():
                refs.append(
                    PipelineRef(
                        state=state_dir.name,
                        source=source_dir.name,
                        module_path=pipeline_file,
                    )
                )
    return refs


def _ensure_project_root_on_path() -> None:
    root = str(PROJECT_ROOT)
    if root not in sys.path:
        sys.path.insert(0, root)


def _load_pipeline(ref: PipelineRef) -> Pipeline:
    _ensure_project_root_on_path()
    module_name = f"projects.{ref.state}.{ref.source}.pipeline"
    module = importlib.import_module(module_name)

    pipeline = getattr(module, "pipeline", None)
    if pipeline is None:
        raise AttributeError(f"{ref.module_path} must define a module-level `pipeline` (Pipeline instance)")
    if not isinstance(pipeline, Pipeline):
        raise TypeError(f"{ref.pipeline_id}: `pipeline` must be a Pipeline instance")
    return pipeline


def discover_pipelines() -> list[Pipeline]:
    pipelines: list[Pipeline] = []
    for ref in _discover_module_paths():
        try:
            pipelines.append(_load_pipeline(ref))
        except Exception:
            logger.exception("failed to load %s", ref.pipeline_id)
            raise
    return pipelines


def list_pipeline_ids() -> list[str]:
    return [ref.pipeline_id for ref in _discover_module_paths()]


def get_pipeline(state: str, source: str) -> Pipeline:
    """Load a single pipeline by state and source slug (for Airflow tasks)."""
    state, source = state.lower(), source.lower()
    for ref in _discover_module_paths():
        if ref.state.lower() == state and ref.source.lower() == source:
            return _load_pipeline(ref)
    raise KeyError(f"no pipeline registered for {state}/{source}")
