"""When a scheduled look at a source should do a real pull (docs/STLT_LOCAL_SCHEDULE.md).

Pure rules, no I/O: `tools/stlt_scheduled.py` supplies the facts and acts on the answer.

Two tiers, by whether the pipeline has a cheap change check (`Pipeline.change_token`):

- **Checked** sources are looked at every run with one small metadata request, and pulled when the
  token differs from the one seen at the last good pull.
- **Unchecked** sources (Power BI, Tableau) can only be checked by pulling everything, so they are
  pulled once a day.

Every source also gets one pull per daily period whatever its token says, so a token that fails to
move cannot hide new data for long. A daily period starts at `DAILY_HOUR` Eastern (evening, after the
Pacific working day) rather than at midnight, and a pull is due when the last good one is older than
the latest such boundary. A machine that was asleep at the boundary therefore catches up on its next run.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, time, timedelta

from dags.delphi_stlt_dashboards.utils.eastern import EASTERN

#: Eastern hour at which the daily pull becomes due (20:00 Eastern is 17:00 Pacific).
DAILY_HOUR = 20
#: Pulls of one source that may fail in one daily period before it is left alone until the next.
MAX_FAILURES = 3


@dataclass
class SourceState:
    """What the scheduler remembers about one source between runs."""

    last_ok: datetime | None = None  # the last pull that finished without error (aware, UTC)
    token: str | None = None  # the change token seen just before that pull
    failures: list[datetime] = field(default_factory=list)  # failed pulls since the last good one


@dataclass(frozen=True)
class Decision:
    pull: bool
    reason: (
        str  # "changed", "daily", "unchanged upstream", "not due", "check failed", "gave up until the next daily pull"
    )


def daily_boundary(now: datetime) -> datetime:
    """The latest `DAILY_HOUR`:00 Eastern at or before `now` (aware)."""
    local = now.astimezone(EASTERN)
    boundary = datetime.combine(local.date(), time(DAILY_HOUR), tzinfo=EASTERN)
    return boundary if boundary <= local else boundary - timedelta(days=1)


def decide(
    state: SourceState, now: datetime, *, checked: bool, token: str | None = None, force: bool = False
) -> Decision:
    """Whether to pull a source now.

    `checked` says the pipeline has a change check; `token` is what it returned (None when the check
    itself failed). `force` pulls regardless (a manual run).
    """
    if force:
        return Decision(True, "forced")
    boundary = daily_boundary(now)
    due_daily = state.last_ok is None or state.last_ok < boundary
    changed = checked and token is not None and token != state.token
    if not (changed or due_daily):
        if not checked:
            return Decision(False, "not due")
        return Decision(False, "check failed" if token is None else "unchanged upstream")
    if sum(1 for failure in state.failures if failure >= boundary) >= MAX_FAILURES:
        return Decision(False, "gave up until the next daily pull")
    return Decision(True, "changed" if changed else "daily")


def after_pull(state: SourceState, now: datetime, *, ok: bool, token: str | None) -> SourceState:
    """The state after a pull: a good one records the token it was pulled under and clears the failures."""
    if ok:
        return SourceState(last_ok=now, token=token if token is not None else state.token, failures=[])
    return SourceState(last_ok=state.last_ok, token=state.token, failures=[*state.failures, now][-10:])
