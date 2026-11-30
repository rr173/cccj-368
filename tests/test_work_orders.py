"""Maintenance work orders: intake, dispatch hold, group start, trial returns.

The contract under test, in order:

* submitting an order for existing stations stops *new* routine claims at once;
  already-valid routine leases may still report / release / expire;
* an order starts only once every station is free of valid routine leases and
  of an earlier order; the whole group starts atomically;
* after start, each station is handed back only by a qualified trial round;
  a failed round requires a fresh round, and a fresh round invalidates the
  previous round's outstanding reports;
* accepted trial reports replay verbatim and conflict when changed;
* hand-back keeps dispatch suppressed while another waiting order exists, and
  that next order can then start.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

UTC = timezone.utc


def at(y, mo, d, h, mi):
    return datetime(y, mo, d, h, mi, tzinfo=UTC)


@pytest.fixture()
def fleet(sched, clock):
    """Two stations with a due daily self-check each."""

    for sid in ("S1", "S2"):
        sched.add_station(sid, sid, "America/New_York")
        sched.add_check(sid, "TEMP", "Thermometer")
        sched.submit_rule(sid, "TEMP", [7], 1, 30, 600, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    return sched


def test_submit_is_idempotent_for_same_set_and_conflicts_on_other_set(fleet):
    first = fleet.submit_work_order("WO-1", ["S2", "S1"], "annual service")
    assert first["status"] == "waiting"
    assert first["stations"] == ["S1", "S2"]

    replay = fleet.submit_work_order("WO-1", ["S1", "S2"])
    assert replay["replayed"] is True
    assert replay["submitted_at"] == first["submitted_at"]

    with pytest.raises(Exception) as excinfo:
        fleet.submit_work_order("WO-1", ["S1"])
    assert getattr(excinfo.value, "code") == "work_order_conflict"

    with pytest.raises(Exception) as excinfo:
        fleet.submit_work_order("WO-2", ["S1", "NOPE"])
    assert getattr(excinfo.value, "code") == "unknown_station"


def test_submission_holds_new_claims_but_existing_lease_survives(fleet, clock):
    lease = fleet.claim("S1", "r1")["claim"]
    assert lease is not None
    fleet.submit_work_order("WO-1", ["S1"])

    # The pre-existing lease can report normally.
    done = fleet.report("S1", lease["task_id"], lease["attempt_token"], "rep-1", {"ok": True})
    assert done["status"] == "completed"

    # New claims are suppressed, both for the sibling task and after due.
    blocked = fleet.claim("S1", "r2")
    assert blocked["claim"] is None
    assert blocked["dispatch_hold"]["work_order_id"] == "WO-1"

    hold = fleet.dispatch_hold("S1")
    assert hold["routine_dispatch_paused"] is True
    assert fleet.dispatch_hold("S2")["routine_dispatch_paused"] is False


def test_existing_lease_may_still_be_released(fleet, clock):
    lease = fleet.claim("S1", "r1")["claim"]
    fleet.submit_work_order("WO-1", ["S1"])
    released = fleet.release("S1", lease["task_id"], lease["attempt_token"])
    assert released["status"] == "waiting_for_reclaim"


def test_start_waits_for_valid_lease_then_begins_for_whole_group(fleet, clock):
    lease = fleet.claim("S1", "r1")["claim"]
    fleet.submit_work_order("WO-1", ["S1", "S2"])

    waiting = fleet.start_work_order("WO-1")
    assert waiting["started"] is False
    assert waiting["status"] == "waiting"
    assert waiting["blockers"] == [{"station_id": "S1", "reason": "active_routine_lease"}]

    # S2 must not have been granted anything at all: no partial start.
    assert fleet.get_work_order("WO-1")["status"] == "waiting"
    assert fleet.get_work_order("WO-1")["started_at"] is None

    done = fleet.report("S1", lease["task_id"], lease["attempt_token"], "rep-1", {"ok": True})
    assert done["status"] == "completed"

    started = fleet.start_work_order("WO-1")
    assert started["started"] is True
    assert started["status"] == "started"
    assert [s["returned"] for s in started["stations_detail"]] == [False, False]

    # Routine dispatch stays suppressed during maintenance.
    assert fleet.claim("S1", "s1-blocked")["claim"] is None
    assert fleet.claim("S2", "s2-blocked")["claim"] is None


def test_start_waits_for_earlier_order_on_any_station(fleet):
    fleet.submit_work_order("WO-A", ["S2"])
    fleet.submit_work_order("WO-B", ["S1", "S2"])

    waiting = fleet.start_work_order("WO-B")
    assert waiting["started"] is False
    assert waiting["blockers"] == [
        {"station_id": "S2", "reason": "earlier_work_order", "work_order_id": "WO-A"}
    ]

    # Disjoint orders start independently.
    assert fleet.start_work_order("WO-A")["started"] is True

    # Until WO-A hands S2 back, WO-B still waits; once returned, it may start.
    fleet.start_round("WO-A", "S2", "round-a-1")
    fleet.report_trial("WO-A", "S2", "round-a-1", "trial-a-1", "qualified", {"ok": True})
    started = fleet.start_work_order("WO-B")
    assert started["started"] is True


def test_cancel_only_waiting_orders(fleet):
    fleet.submit_work_order("WO-A", ["S1"])
    cancelled = fleet.cancel_work_order("WO-A")
    assert cancelled["status"] == "cancelled"
    # Cancelling frees the hold.
    assert fleet.dispatch_hold("S1")["routine_dispatch_paused"] is False
    # Cancelling twice is an idempotent replay.
    assert fleet.cancel_work_order("WO-A")["status"] == "cancelled"

    fleet.submit_work_order("WO-B", ["S1"])
    fleet.start_work_order("WO-B")
    with pytest.raises(Exception) as excinfo:
        fleet.cancel_work_order("WO-B")
    assert getattr(excinfo.value, "code") == "work_order_started"


def test_failed_round_requires_new_round_and_invalidates_old(fleet):
    fleet.submit_work_order("WO-1", ["S1"])
    fleet.start_work_order("WO-1")
    r1 = fleet.start_round("WO-1", "S1", "round-1")
    assert r1["round_no"] == 1

    failed = fleet.report_trial(
        "WO-1", "S1", "round-1", "rep-1", "failed", {"error": "vibration"}
    )
    assert failed["outcome"] == "failed"
    assert failed["returned"] is False
    assert failed["station_state"] == "failed_awaiting_new_round"

    # Replaying the accepted failed report still works.
    replay = fleet.report_trial("WO-1", "S1", "round-1", "rep-1", "failed", {"error": "vibration"})
    assert replay["replayed"] is True
    # Changing its content conflicts.
    with pytest.raises(Exception) as excinfo:
        fleet.report_trial("WO-1", "S1", "round-1", "rep-1", "qualified", {"ok": True})
    assert getattr(excinfo.value, "code") == "report_id_conflict"

    # The failed round is decided; it cannot accept a second result.
    with pytest.raises(Exception) as excinfo:
        fleet.report_trial("WO-1", "S1", "round-1", "rep-2", "qualified", {"ok": True})
    assert getattr(excinfo.value, "code") == "round_superseded"

    r2 = fleet.start_round("WO-1", "S1", "round-2")
    assert r2["round_no"] == 2

    # The old round's outstanding reports are now dead, even if never used.
    with pytest.raises(Exception) as excinfo:
        fleet.report_trial("WO-1", "S1", "round-1", "rep-3", "qualified", {"ok": True})
    assert getattr(excinfo.value, "code") == "round_superseded"

    returned = fleet.report_trial("WO-1", "S1", "round-2", "rep-4", "qualified", {"ok": True})
    assert returned["returned"] is True
    assert returned["work_order_status"] == "completed"


def test_round_accepts_only_one_result(fleet):
    fleet.submit_work_order("WO-1", ["S1"])
    fleet.start_work_order("WO-1")
    fleet.start_round("WO-1", "S1", "round-1")
    fleet.report_trial("WO-1", "S1", "round-1", "rep-1", "qualified", {})
    with pytest.raises(Exception) as excinfo:
        fleet.report_trial("WO-1", "S1", "round-1", "rep-2", "failed", {})
    assert getattr(excinfo.value, "code") == "station_returned"
    with pytest.raises(Exception) as excinfo:
        fleet.start_round("WO-1", "S1", "round-2")
    assert getattr(excinfo.value, "code") == "station_returned"


def test_new_round_can_be_started_before_previous_is_decided(fleet):
    fleet.submit_work_order("WO-1", ["S1"])
    fleet.start_work_order("WO-1")
    fleet.start_round("WO-1", "S1", "round-1")
    fleet.start_round("WO-1", "S1", "round-2")
    with pytest.raises(Exception) as excinfo:
        fleet.report_trial("WO-1", "S1", "round-1", "rep-1", "qualified", {})
    assert getattr(excinfo.value, "code") == "round_superseded"
    assert fleet.report_trial("WO-1", "S1", "round-2", "rep-2", "qualified", {})["returned"]


def test_all_stations_returned_completes_order(fleet):
    fleet.submit_work_order("WO-1", ["S1", "S2"])
    fleet.start_work_order("WO-1")
    fleet.start_round("WO-1", "S1", "r1")
    fleet.report_trial("WO-1", "S1", "r1", "p1", "qualified", {})
    order = fleet.get_work_order("WO-1")
    assert order["status"] == "started"
    assert [s["returned"] for s in order["stations_detail"]] == [True, False]

    fleet.start_round("WO-1", "S2", "r2")
    final = fleet.report_trial("WO-1", "S2", "r2", "p2", "qualified", {})
    assert final["work_order_status"] == "completed"
    order = fleet.get_work_order("WO-1")
    assert order["status"] == "completed"
    assert order["completed_at"] is not None

    # No active order remains: routine dispatch resumes and pending tasks can
    # still be claimed while inside their original deadline.
    assert fleet.dispatch_hold("S1")["routine_dispatch_paused"] is False
    resumed = fleet.claim("S1", "after-1")["claim"]
    assert resumed is not None


def test_routine_ledger_still_books_missed_during_maintenance(fleet, clock):
    fleet.submit_work_order("WO-1", ["S1"])
    # Routine deadlines continue to run; after them the task is missed.
    clock.set(at(2026, 11, 1, 9, 0))  # 05:30 + 600 min = 15:30Z, still inside
    rows = fleet.ledger("S1", date(2026, 11, 1), date(2026, 11, 1))["entries"]
    assert all(r["status"] == "pending" for r in rows)
    # Hands-back do not resurrect a missed task: maintenance pauses *claims*,
    # not the routine clock.
    clock.set(at(2026, 11, 1, 17, 0))
    fleet.start_work_order("WO-1")
    fleet.start_round("WO-1", "S1", "r1")
    fleet.report_trial("WO-1", "S1", "r1", "p1", "qualified", {})
    assert fleet.claim("S1", "late")["claim"] is None  # missed by deadline


def test_restart_preserves_work_order_state(make_scheduler, clock):
    first, db1 = make_scheduler()
    for sid in ("S1", "S2"):
        first.add_station(sid, sid, "America/New_York")
    clock.set(at(2026, 11, 1, 5, 30))
    first.submit_work_order("WO-1", ["S1", "S2"])
    first.start_work_order("WO-1")
    first.start_round("WO-1", "S1", "round-1")
    first.report_trial("WO-1", "S1", "round-1", "rep-1", "qualified", {"ok": True})
    db1.close()

    second, db2 = make_scheduler()
    try:
        order = second.get_work_order("WO-1")
        assert order["status"] == "started"
        returned = {s["station_id"]: s["returned"] for s in order["stations_detail"]}
        assert returned == {"S1": True, "S2": False}
        assert second.dispatch_hold("S2")["routine_dispatch_paused"] is True
        # An accepted report still replays after restart.
        replay = second.report_trial(
            "WO-1", "S1", "round-1", "rep-1", "qualified", {"ok": True}
        )
        assert replay["replayed"] is True
    finally:
        db2.close()


def test_rounds_and_reports_are_queryable(fleet):
    fleet.submit_work_order("WO-1", ["S1"])
    fleet.start_work_order("WO-1")
    fleet.start_round("WO-1", "S1", "round-1")
    fleet.report_trial("WO-1", "S1", "round-1", "rep-1", "failed", {"why": "noisy"})
    fleet.start_round("WO-1", "S1", "round-2")
    fleet.report_trial("WO-1", "S1", "round-2", "rep-2", "qualified", {"why": "fixed"})

    rounds = fleet.get_work_order("WO-1")["stations_detail"][0]["rounds"]
    assert [(r["round_no"], r["state"]) for r in rounds] == [
        (1, "failed"),
        (2, "qualified"),
    ]
    reports = fleet.list_trial_reports("WO-1")
    assert [r["report_id"] for r in reports] == ["rep-1", "rep-2"]
    assert [r["outcome"] for r in reports] == ["failed", "qualified"]


def test_hand_back_keeps_dispatch_paused_for_overlapping_waiting_order(fleet):
    """A returned station is released from *its* order only."""

    fleet.submit_work_order("WO-A", ["S1", "S2"])
    fleet.submit_work_order("WO-B", ["S1"])
    fleet.start_work_order("WO-A")
    fleet.start_round("WO-A", "S1", "a-1")
    fleet.report_trial("WO-A", "S1", "a-1", "a-p1", "qualified", {})

    # WO-A still holds S2, but S1 is held by the waiting WO-B.
    hold = fleet.dispatch_hold("S1")
    assert hold["routine_dispatch_paused"] is True
    assert (hold["work_order_id"], hold["reason"]) == ("WO-B", "work_order_waiting")

    # The next order starts now, and S1 stays paused under its maintenance.
    started = fleet.start_work_order("WO-B")
    assert started["started"] is True
    assert fleet.dispatch_hold("S1")["reason"] == "work_order_maintenance"
    assert fleet.claim("S1", "while-b")["claim"] is None

    fleet.start_round("WO-B", "S1", "b-1")
    fleet.report_trial("WO-B", "S1", "b-1", "b-p1", "qualified", {})
    assert fleet.dispatch_hold("S1")["routine_dispatch_paused"] is False


def test_routine_task_due_after_hand_back_remains_claimable(fleet, clock):
    """Maintenance only pauses claims; the routine clock keeps its own limits."""

    fleet.submit_work_order("WO-1", ["S1"])
    fleet.start_work_order("WO-1")
    fleet.start_round("WO-1", "S1", "r1")
    fleet.report_trial("WO-1", "S1", "r1", "p1", "qualified", {})
    # The 01:30 local self-check is still inside its 600-minute window.
    claim = fleet.claim("S1", "after")["claim"]
    assert claim is not None
    assert claim["agreed_utc_time"] == "2026-11-01T05:30:00.000Z"


def test_report_with_new_round_id_opens_a_round(fleet):
    """Submitting under a fresh round id is enough to begin the trial run."""

    fleet.submit_work_order("WO-1", ["S1"])
    fleet.start_work_order("WO-1")
    first = fleet.report_trial("WO-1", "S1", "trial-round-1", "p1", "failed", {})
    assert first["round_no"] == 1
    # A report under a new round id opens round 2 and invalidates round 1.
    second = fleet.report_trial("WO-1", "S1", "trial-round-2", "p2", "qualified", {})
    assert second["round_no"] == 2
    assert second["returned"] is True
    rounds = fleet.get_work_order("WO-1")["stations_detail"][0]["rounds"]
    assert [(r["round_no"], r["state"]) for r in rounds] == [
        (1, "failed"),
        (2, "qualified"),
    ]
