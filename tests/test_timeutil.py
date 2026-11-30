"""Pure scheduling logic tests: DST resolution and rule selection."""

from __future__ import annotations

import sys
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "_vendor_libs"))

from scheduler.timeutil import (  # noqa: E402
    Rule,
    occurrences_for_rule,
    resolve_local_wall_time,
    select_rule,
)

NY = ZoneInfo("America/New_York")
UTC = timezone.utc


def rule(**overrides) -> Rule:
    base = dict(
        rule_id=1,
        check_id="c1",
        station_id="s1",
        weekdays=(7,),
        local_hour=1,
        local_minute=30,
        duration_minutes=60,
        effective_local_date=date(2026, 1, 1),
        submitted_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    base.update(overrides)
    return Rule(**base)


def test_normal_wall_time_has_one_instant():
    instants = resolve_local_wall_time(NY, date(2026, 11, 2), 1, 30)
    assert instants == [datetime(2026, 11, 2, 6, 30, tzinfo=UTC)]


def test_repeated_hour_resolves_to_two_instants_in_utc_order():
    instants = resolve_local_wall_time(NY, date(2026, 11, 1), 1, 30)
    assert instants == [
        datetime(2026, 11, 1, 5, 30, tzinfo=UTC),  # EDT, fold=0
        datetime(2026, 11, 1, 6, 30, tzinfo=UTC),  # EST, fold=1
    ]


def test_gap_time_does_not_exist():
    assert resolve_local_wall_time(NY, date(2026, 3, 8), 2, 30) == []


def test_occurrences_assign_slots_by_utc_order_and_deadline():
    occs = occurrences_for_rule(rule(), NY, date(2026, 11, 1))
    assert [o.slot for o in occs] == [0, 1]
    assert occs[0].utc_start == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    assert occs[1].utc_start == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
    assert occs[1].deadline - occs[1].utc_start == __import__("datetime").timedelta(minutes=60)


def test_gap_yields_skipped_marker():
    occs = occurrences_for_rule(rule(local_hour=2, local_minute=30), NY, date(2026, 3, 8))
    assert len(occs) == 1 and occs[0].skipped


def test_rule_weekday_filter():
    assert occurrences_for_rule(rule(weekdays=(1,)), NY, date(2026, 11, 1)) == []
    assert occurrences_for_rule(rule(weekdays=(7,)), NY, date(2026, 11, 1))


def test_select_latest_effective_rule_and_submission_tiebreak():
    old = rule(rule_id=1, effective_local_date=date(2026, 1, 1))
    newer = rule(rule_id=2, effective_local_date=date(2026, 6, 1), local_hour=3)
    same_day_later = rule(
        rule_id=3,
        effective_local_date=date(2026, 6, 1),
        local_hour=4,
        submitted_at=datetime(2026, 2, 1, tzinfo=UTC),
    )
    d = date(2026, 7, 1)
    assert select_rule([old, newer], d).rule_id == 2
    assert select_rule([old, newer, same_day_later], d).rule_id == 3


def test_no_rule_effective_means_no_schedule():
    later = rule(effective_local_date=date(2027, 1, 1))
    assert select_rule([later], date(2026, 7, 1)) is None
