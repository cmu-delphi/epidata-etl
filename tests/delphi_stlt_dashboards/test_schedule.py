"""The scheduler's rules: cheap checks decide for checked sources, everything is pulled once per daily period."""

from datetime import datetime, timedelta, timezone

from dags.delphi_stlt_dashboards.utils.schedule import (
    MAX_FAILURES,
    SourceState,
    after_pull,
    daily_boundary,
    decide,
)

# 2026-12-10 is in Eastern Standard Time (UTC-5): 20:00 Eastern is 01:00 UTC the next day.
BOUNDARY = datetime(2026, 12, 10, 1, 0, tzinfo=timezone.utc)  # Dec 9, 20:00 Eastern
NOON = datetime(2026, 12, 10, 17, 0, tzinfo=timezone.utc)  # Dec 10, 12:00 Eastern


def test_daily_boundary_is_the_latest_evening():
    assert daily_boundary(NOON) == BOUNDARY
    assert daily_boundary(BOUNDARY) == BOUNDARY
    assert daily_boundary(BOUNDARY - timedelta(seconds=1)) == BOUNDARY - timedelta(days=1)


def test_unchecked_source_is_pulled_once_per_daily_period():
    fresh = SourceState(last_ok=BOUNDARY + timedelta(hours=1))
    assert decide(fresh, NOON, checked=False).reason == "not due"
    stale = SourceState(last_ok=BOUNDARY - timedelta(hours=1))
    assert decide(stale, NOON, checked=False).reason == "daily"
    assert decide(SourceState(), NOON, checked=False).pull
    # A machine asleep at the boundary catches up on its next run, however late.
    assert decide(stale, BOUNDARY + timedelta(hours=20), checked=False).pull


def test_checked_source_follows_its_token():
    state = SourceState(last_ok=BOUNDARY + timedelta(hours=1), token="t1")
    same = decide(state, NOON, checked=True, token="t1")
    assert (same.pull, same.reason) == (False, "unchanged upstream")
    changed = decide(state, NOON, checked=True, token="t2")
    assert (changed.pull, changed.reason) == (True, "changed")
    # A failed check is not a reason to pull, and not a reason to skip the daily pull.
    broken = decide(state, NOON, checked=True, token=None)
    assert (broken.pull, broken.reason) == (False, "check failed")
    stale = SourceState(last_ok=BOUNDARY - timedelta(hours=1), token="t1")
    assert decide(stale, NOON, checked=True, token=None).reason == "daily"
    # An unchanged token still gets the daily pull.
    assert decide(stale, NOON, checked=True, token="t1").reason == "daily"


def test_failures_are_retried_a_few_times_then_left_until_the_next_period():
    state = SourceState(last_ok=BOUNDARY - timedelta(days=1))
    for attempt in range(MAX_FAILURES):
        assert decide(state, NOON, checked=False).pull
        state = after_pull(state, NOON + timedelta(minutes=attempt), ok=False, token=None)
    gave_up = decide(state, NOON, checked=False)
    assert (gave_up.pull, gave_up.reason) == (False, "gave up until the next daily pull")
    # The next period starts afresh; a good pull clears the failures and keeps the token it ran under.
    tomorrow = NOON + timedelta(days=1)
    assert decide(state, tomorrow, checked=False).pull
    done = after_pull(state, tomorrow, ok=True, token="t9")
    assert (done.last_ok, done.token, done.failures) == (tomorrow, "t9", [])


def test_force_pulls_whatever_the_state():
    state = SourceState(last_ok=NOON, token="t1")
    assert decide(state, NOON, checked=True, token="t1", force=True).pull
