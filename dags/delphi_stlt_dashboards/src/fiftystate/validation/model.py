"""Verdict shapes for the deterministic validation layer (AGENTS.md).

One standardized shape for all pipelines: a `Verdict` per pipeline-run, holding
per-check `CheckResult`s, each green/yellow/red, so the future Tier-2 triage
agent and back-testing consume one format.

Two runners, two cadences, ONE store: the deterministic ("structural") checks
here run per-pull; `fiftystate.semval` will run as a separate cron job and
append verdicts with family="semantic" into the same store later. To make that
safe for independent processes, the store is a directory of per-run JSONL
files (data/validation/verdicts/{family}/{date}/...), never a single mutable
file. Severity policy is per-family: semantic checks are capped at YELLOW —
external disagreement can flag a pipeline for triage but never hard-fail it,
since divergence can't prove which side of the pair is at fault.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

from fiftystate.common.paths import DATA_ROOT

logger = logging.getLogger("fiftystate.validation")

VALIDATION_DIR = DATA_ROOT / "validation"


class Status(str, Enum):
    GREEN = "green"
    YELLOW = "yellow"
    RED = "red"


_SEVERITY = {Status.GREEN: 0, Status.YELLOW: 1, Status.RED: 2}

# Per-family severity ceiling. Families absent here are uncapped. Applied when
# checks are assembled into a Verdict, so stored records already respect policy.
FAMILY_MAX_SEVERITY: dict[str, Status] = {"semantic": Status.YELLOW}


def worst(statuses: list[Status]) -> Status:
    if not statuses:
        return Status.GREEN
    return max(statuses, key=lambda s: _SEVERITY[s])


def cap_status(status: Status, family: str) -> Status:
    cap = FAMILY_MAX_SEVERITY.get(family)
    if cap is not None and _SEVERITY[status] > _SEVERITY[cap]:
        return cap
    return status


@dataclass
class CheckResult:
    """One deterministic check outcome.

    family tags the check's source/runner: "structural" for the deterministic
    per-pull checks in this package, "semantic" for semval's cron-driven
    cross-source comparisons (future). Severity is capped per family
    (FAMILY_MAX_SEVERITY) when assembled into a Verdict.

    stage distinguishes failure semantics for the consumer:
    - "ingest": raw-artifact problem -> requeue/notify signal, NOT a fix agent.
    - "output": processed-output problem -> yellow feeds triage, red feeds alert/fix.
    """

    check: str
    stage: str
    status: Status
    name: str = ""  # frame/part/column the check applies to; "" = whole pipeline
    note: str = ""
    observed: Any = None
    expected: Any = None
    family: str = "structural"

    def to_dict(self) -> dict[str, Any]:
        return {
            "check": self.check,
            "family": self.family,
            "stage": self.stage,
            "status": self.status.value,
            "name": self.name,
            "note": self.note,
            "observed": self.observed,
            "expected": self.expected,
        }


@dataclass
class Verdict:
    pipeline_id: str
    state: str
    source: str
    run_ts: datetime
    as_of: date | None
    overall: Status
    checks: list[CheckResult] = field(default_factory=list)

    @classmethod
    def from_checks(
        cls,
        *,
        pipeline_id: str,
        state: str,
        source: str,
        as_of: date | None,
        checks: list[CheckResult],
        run_ts: datetime | None = None,
    ) -> "Verdict":
        capped = [replace(c, status=cap_status(c.status, c.family)) for c in checks]
        return cls(
            pipeline_id=pipeline_id,
            state=state,
            source=source,
            run_ts=run_ts or datetime.now(timezone.utc),
            as_of=as_of,
            overall=worst([c.status for c in capped]),
            checks=capped,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_ts": self.run_ts.isoformat(),
            "as_of": self.as_of.isoformat() if self.as_of else None,
            "pipeline_id": self.pipeline_id,
            "state": self.state,
            "source": self.source,
            "overall": self.overall.value,
            "checks": [c.to_dict() for c in self.checks],
        }

    def non_green(self) -> list[CheckResult]:
        return [c for c in self.checks if c.status is not Status.GREEN]


def verdicts_dir(family: str = "structural") -> Path:
    return VALIDATION_DIR / "verdicts" / family


def append_verdict(verdict: Verdict, family: str = "structural") -> Path:
    """Persist one verdict as its own JSONL file under the family's partition.

    Per-run files (never a shared mutable file) so independent runners — the
    per-pull structural validator and semval's future cron job — can write to
    the same store without coordination. Readers glob
    data/validation/verdicts/**/*.jsonl.
    """
    day_dir = verdicts_dir(family) / verdict.run_ts.strftime("%Y-%m-%d")
    day_dir.mkdir(parents=True, exist_ok=True)
    stamp = verdict.run_ts.strftime("%H%M%S%f")
    path = day_dir / f"{stamp}_{verdict.state.lower()}_{verdict.source.lower()}_{os.getpid()}.jsonl"
    path.write_text(json.dumps(verdict.to_dict(), default=str) + "\n")
    return path
