"""Deterministic validation layer (AGENTS.md) — runs every pull, no LLM.

See notes/STATE.md for the design.
"""

from fiftystate.validation.core import validate_pipeline
from fiftystate.validation.model import CheckResult, Status, Verdict

__all__ = ["CheckResult", "Status", "Verdict", "validate_pipeline"]
