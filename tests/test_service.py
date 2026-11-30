"""Domain behaviour tests: materialization, rule edits, leases and reports."""

from __future__ import annotations

import json
from datetime import date, datetime, time, timedelta, timezone

import pytest

UTC = timezone.utc


def at(y, mo, d, h, mi, tz=UTC):
    return datetime(y, mo, d, h, mi, tzinfo=tz)


@pytest.fixture()
def station(sched):
    return sched.add_station("S1", "Arctic", "America/New_York")


def entries(sched, start, end, check="TEMP"):
    return sched.ledger("S1", date.fromisoformat(start), date.fromisoformat(end), check)["entries"]


# ---------------------------------------------------------------------------
# Baseline materialization and ledger fields
# ---------------------------------------------------------------------------
def test_ledger_reports_each_requirement_field(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 60, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 40))  # due, not yet claimed
    rows = entries(sched, "2026-11-01", "2026-11-01")
    assert len(rows) == 2  # repeated hour fires twice
    first, second = rows
    assert first["occurrence_no"] == 1
    assert first["agreed_utc_time"] == "2026-11-01T05:30:00.000Z"
    assert first["status"] == "pending"
    assert first["task_id"] is not None
    assert second["agreed_utc_time"] == "2026-11-01T06:30:00.000Z"


def test_no_rule_effective_yet_means_empty_ledger(sched, station):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 60, date(2026, 11, 8))
    assert entries(sched, "2026-11-01", "2026-11-01") == []


def test_gap_day_is_reported_as_skipped(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 2, 30, 60, date(2026, 3, 1))
    rows = entries(sched, "2026-03-08", "2026-03-08")
    assert len(rows) == 1 and rows[0]["status"] == "skipped"
    assert rows[0]["agreed_utc_time"] is None
    assert rows[0]["reason"] == "local_time_nonexistent"


def test_weekday_change_is_governed_by_newest_effective_rule(sched, station):
    sched.add_check("S1", "TEMP", "Thermometer")
    # Sunday fires.
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 60, date(2026, 11, 1))
    # Later effective rule fires Monday only; Sunday after that date is unscheduled.
    sched.submit_rule("S1", "TEMP", [1], 1, 30, 60, date(2026, 11, 2))
    assert entries(sched, "2026-11-01", "2026-11-01")[0]["status"] == "pending"
    assert entries(sched, "2026-11-02", "2026-11-02")[0]["status"] == "pending"
    assert entries(sched, "2026-11-08", "2026-11-08") == []


# ---------------------------------------------------------------------------
# Claim / report
# ---------------------------------------------------------------------------
def test_claim_requires_due_time_and_returns_lease(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 60, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 29))
    assert sched.claim("S1", "r0")["claim"] is None
    clock.set(at(2026, 11, 1, 5, 30))
    result = sched.claim("S1", "r1", executor_id="dev-a")
    claim = result["claim"]
    assert claim["occurrence_no"] == 1
    assert claim["lease_until"] == "2026-11-01T05:35:00.000Z"
    task = sched.get_task("S1", claim["task_id"])
    assert task["status"] == "claimed"
    assert task["attempts"][0]["closed"] == "open"


def test_lease_never_exceeds_deadline(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 3, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 31))
    claim = sched.claim("S1", "r1", lease_seconds=600)["claim"]
    assert claim["lease_until"] == claim["deadline_utc"]


def test_missing_wall_clock_time_has_no_claim(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 2, 30, 60, date(2026, 3, 10))
    clock.set(at(2026, 3, 8, 3, 0))
    assert sched.claim("S1", "r1")["claim"] is None


def test_completion_and_idempotent_replay(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 60, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    claim = sched.claim("S1", "r1")["claim"]
    body = {"temperature_c": -3.5}
    first = sched.report("S1", claim["task_id"], claim["attempt_token"], "rep-1", body)
    assert first["status"] == "completed"
    replay = sched.report("S1", claim["task_id"], claim["attempt_token"], "rep-1", body)
    assert replay["replayed"] is True
    assert replay["accepted_at"] == first["accepted_at"]
    with pytest.raises(Exception) as excinfo:
        sched.report("S1", claim["task_id"], claim["attempt_token"], "rep-1", {"temperature_c": 1})
    assert getattr(excinfo.value, "code") == "report_id_conflict"


def test_claimed_task_stays_frozen_after_rule_change(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 60, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    claim = sched.claim("S1", "r1")["claim"]
    sched.report("S1", claim["task_id"], claim["attempt_token"], "rep-1", {"ok": True})
    # New rule changes the local time; completed task must not be reissued.
    sched.submit_rule("S1", "TEMP", [7], 2, 0, 60, date(2026, 11, 1))
    rows = entries(sched, "2026-11-01", "2026-11-01")
    completed = [r for r in rows if r["status"] == "completed"]
    assert len(completed) == 1
    assert completed[0]["agreed_utc_time"] == "2026-11-01T05:30:00.000Z"
    assert completed[0]["accepted_report"]["result"] == {"ok": True}
    # The claim stays tied to its original UTC and task id.
    assert completed[0]["task_id"] == claim["task_id"]


def test_claimed_first_keeps_old_time_while_new_rule_drives_unclaimed_second(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 180, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    first = sched.claim("S1", "r1")["claim"]
    assert first["occurrence_no"] == 1
    # Move the rule to 01:45; first firing is frozen at 05:30 UTC.
    sched.submit_rule("S1", "TEMP", [7], 1, 45, 180, date(2026, 11, 1))
    task = sched.get_task("S1", first["task_id"])
    assert task["agreed_utc_time"] == "2026-11-01T05:30:00.000Z"


def test_new_rule_removes_unclaimed_second_occurrence(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 240, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 0))
    rows = entries(sched, "2026-11-01", "2026-11-01")
    assert [r["occurrence_no"] for r in rows] == [1, 2]
    # Move the rule outside the repeated hour: no second firing now exists.
    sched.submit_rule("S1", "TEMP", [7], 0, 30, 240, date(2026, 11, 1))
    rows = entries(sched, "2026-11-01", "2026-11-01")
    assert [r["occurrence_no"] for r in rows] == [1]


def test_missed_at_deadline_right_endpoint(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 30, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    claim = sched.claim("S1", "r1")["claim"]
    clock.set(at(2026, 11, 1, 6, 0))  # exactly the deadline
    assert sched.claim("S1", "r2")["claim"] is None
    with pytest.raises(Exception) as excinfo:
        sched.report("S1", claim["task_id"], claim["attempt_token"], "rep-1", {"ok": True})
    assert getattr(excinfo.value, "code") == "task_missed"
    assert sched.get_task("S1", claim["task_id"])["status"] == "missed"


# ---------------------------------------------------------------------------
# Reclaim after lease expiry
# ---------------------------------------------------------------------------
def test_expired_lease_can_be_reclaimed_with_new_token(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 300, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    first = sched.claim("S1", "r1", lease_seconds=60)["claim"]
    clock.set(at(2026, 11, 1, 5, 31))  # lease expired, deadline not reached
    assert sched.get_task("S1", first["task_id"])["waiting_for_reclaim"] is True
    again = sched.claim("S1", "r2", lease_seconds=60)["claim"]
    assert again["task_id"] == first["task_id"]
    assert again["attempt_token"] != first["attempt_token"]
    assert again["attempt_no"] == 2
    # The stale token must be rejected.
    with pytest.raises(Exception) as excinfo:
        sched.report("S1", first["task_id"], first["attempt_token"], "rep-old", {"ok": True})
    assert getattr(excinfo.value, "code") == "lease_expired"
    # The new one works.
    assert (
        sched.report("S1", again["task_id"], again["attempt_token"], "rep-new", {"ok": True})[
            "status"
        ]
        == "completed"
    )


def test_claim_request_idempotency(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 300, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    first = sched.claim("S1", "req-1")
    replay = sched.claim("S1", "req-1")
    assert replay["replayed"] is True
    assert replay["claim"] == first["claim"]
    with pytest.raises(Exception) as excinfo:
        sched.claim("S1", "req-1", executor_id="other")
    assert getattr(excinfo.value, "code") == "request_id_conflict"


def test_empty_claim_result_is_also_idempotent(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 300, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 4, 0))
    first = sched.claim("S1", "req-empty")
    assert first["claim"] is None
    clock.set(at(2026, 11, 1, 5, 30))
    replay = sched.claim("S1", "req-empty")
    assert replay["replayed"] is True
    assert replay["claim"] is None


# ---------------------------------------------------------------------------
# Station single-device rule
# ---------------------------------------------------------------------------
def test_same_station_device_is_exclusive_while_lease_valid(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.add_check("S1", "PRESSURE", "Barometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 600, date(2026, 11, 1))
    sched.submit_rule("S1", "PRESSURE", [7], 1, 35, 600, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 40))
    first = sched.claim("S1", "r1")["claim"]
    assert first is not None
    assert sched.claim("S1", "r2")["claim"] is None  # still leased
    clock.set(at(2026, 11, 1, 5, 46))  # lease expired
    second = sched.claim("S1", "r3")["claim"]
    assert second is not None


def test_claim_order_is_utc_then_check_id_then_slot(sched, station, clock):
    sched.add_check("S1", "B", "B")
    sched.add_check("S1", "A", "A")
    sched.submit_rule("S1", "B", [7], 1, 30, 600, date(2026, 11, 1))
    sched.submit_rule("S1", "A", [7], 1, 30, 600, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    claim = sched.claim("S1", "r1")["claim"]
    assert claim["check_id"] == "A"


def test_no_claim_after_deadline_and_before_due(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 30, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 6, 0))
    assert sched.claim("S1", "r1")["claim"] is None


def test_release_via_stale_token_cannot_clear_a_later_attempt(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 300, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    first = sched.claim("S1", "r1", lease_seconds=30)["claim"]
    clock.set(at(2026, 11, 1, 5, 31))
    second = sched.claim("S1", "r2", lease_seconds=30)["claim"]
    assert second["task_id"] == first["task_id"]
    # Expired token cannot release the new occupancy.
    with pytest.raises(Exception) as excinfo:
        sched.release("S1", first["task_id"], first["attempt_token"])
    assert getattr(excinfo.value, "code") == "lease_expired"
    # The current token can, and the task becomes reclaimable before its deadline.
    released = sched.release("S1", second["task_id"], second["attempt_token"])
    assert released["status"] == "waiting_for_reclaim"
    assert sched.get_task("S1", second["task_id"])["waiting_for_reclaim"] is True
    third = sched.claim("S1", "r3", lease_seconds=30)["claim"]
    assert third["task_id"] == second["task_id"]
    assert third["attempt_no"] == 3


def test_reclaimed_task_still_cannot_run_past_deadline(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 60, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    first = sched.claim("S1", "r1", lease_seconds=10)["claim"]
    clock.set(at(2026, 11, 1, 5, 31))
    second = sched.claim("S1", "r2", lease_seconds=3600)["claim"]
    # Lease is capped at the deadline even on reclaim.
    assert second["lease_until"] == "2026-11-01T06:30:00.000Z"
    clock.set(at(2026, 11, 1, 6, 30))
    with pytest.raises(Exception) as excinfo:
        sched.report("S1", second["task_id"], second["attempt_token"], "rep", {"ok": 1})
    assert getattr(excinfo.value, "code") == "task_missed"


def test_claimed_second_occurrence_survives_rule_that_removes_repeated_hour(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 600, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    first = sched.claim("S1", "r0")["claim"]
    sched.report("S1", first["task_id"], first["attempt_token"], "rep-1", {"first": True})
    clock.set(at(2026, 11, 1, 6, 30))
    second = sched.claim("S1", "r1")["claim"]
    assert second["occurrence_no"] == 2
    sched.report("S1", second["task_id"], second["attempt_token"], "rep-2", {"second": True})
    # Rule moves to 00:30 local: the repeated hour (and hence slot 1) is gone.
    sched.submit_rule("S1", "TEMP", [7], 0, 30, 600, date(2026, 11, 1))
    rows = entries(sched, "2026-11-01", "2026-11-01")
    second_row = next(r for r in rows if r["task_id"] == second["task_id"])
    assert second_row["status"] == "completed"
    assert second_row["agreed_utc_time"] == "2026-11-01T06:30:00.000Z"
    assert second_row["detached_from_current_rule"] is True
    assert second_row["accepted_report"]["report_id"] == "rep-2"
    # No replacement task is handed out for the completed occurrence.
    clock.set(at(2026, 11, 1, 7, 0))
    claimed = sched.claim("S1", "r2")["claim"]
    assert claimed is None


# ---------------------------------------------------------------------------
# Restart safety
# ---------------------------------------------------------------------------
def test_restart_preserves_tasks_leases_and_tokens(make_scheduler, clock, db_path):
    first, db1 = make_scheduler()
    first.add_station("S1", "Arctic", "America/New_York")
    first.add_check("S1", "TEMP", "Thermometer")
    first.submit_rule("S1", "TEMP", [7], 1, 30, 300, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    claim = first.claim("S1", "r1")["claim"]
    db1.close()

    second, db2 = make_scheduler()
    try:
        task = second.get_task("S1", claim["task_id"])
        assert task["status"] == "claimed"
        assert task["attempts"][0]["attempt_id"] == claim["attempt_id"]
        # The token still works after the restart.
        result = second.report("S1", claim["task_id"], claim["attempt_token"], "rep-1", {"ok": 1})
        assert result["status"] == "completed"
        # Claim replay also survives the restart.
        assert second.claim("S1", "r1")["replayed"] is True
    finally:
        db2.close()


def test_reclaim_after_rule_change_moves_second_occurrence_start(sched, station, clock):
    """Changing the time after the first occurrence was claimed.

    The fired-and-claimed first occurrence keeps 05:30Z. The *unclaimed* second
    occurrence is re-derived from the new rule. Claiming it then yields the new
    UTC time while preserving the slot-1 identity, and the reclaimed attempt
    keeps freezing it.
    """

    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 300, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    first = sched.claim("S1", "r1")["claim"]
    assert first["occurrence_no"] == 1
    sched.report("S1", first["task_id"], first["attempt_token"], "rep-1", {"ok": True})

    # Rule moves to 01:50 local for the same date after the first was claimed.
    sched.submit_rule("S1", "TEMP", [7], 1, 50, 300, date(2026, 11, 1))
    rows = entries(sched, "2026-11-01", "2026-11-01")
    by_no = {r["occurrence_no"]: r for r in rows}
    assert by_no[1]["agreed_utc_time"] == "2026-11-01T05:30:00.000Z"
    assert by_no[1]["task_id"] == first["task_id"]
    assert by_no[2]["agreed_utc_time"] == "2026-11-01T06:50:00.000Z"

    clock.set(at(2026, 11, 1, 6, 50))
    second = sched.claim("S1", "r2", lease_seconds=30)["claim"]
    assert second["occurrence_no"] == 2
    assert second["agreed_utc_time"] == "2026-11-01T06:50:00.000Z"

    # Once claimed it is frozen: another rule version cannot move it.
    sched.submit_rule("S1", "TEMP", [7], 2, 15, 300, date(2026, 11, 1))
    task = sched.get_task("S1", second["task_id"])
    assert task["agreed_utc_time"] == "2026-11-01T06:50:00.000Z"

    # Expire that lease and reclaim the same frozen task.
    clock.set(at(2026, 11, 1, 6, 51))
    again = sched.claim("S1", "r3", lease_seconds=30)["claim"]
    assert again["task_id"] == second["task_id"]
    assert again["agreed_utc_time"] == "2026-11-01T06:50:00.000Z"
    assert again["attempt_no"] == 2


def test_new_rule_adds_second_occurrence_that_did_not_exist_before(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    # 00:30 local is unique.
    sched.submit_rule("S1", "TEMP", [7], 0, 30, 600, date(2026, 11, 1))
    clock.set(at(2026, 10, 31, 0, 0))
    rows = entries(sched, "2026-11-01", "2026-11-01")
    assert [r["occurrence_no"] for r in rows] == [1]
    # 01:30 local is repeated: a second occurrence appears.
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 600, date(2026, 11, 1))
    rows = entries(sched, "2026-11-01", "2026-11-01")
    assert [r["occurrence_no"] for r in rows] == [1, 2]


def test_unclaimed_missed_occurrence_can_be_rescheduled_by_new_rule(sched, station, clock):
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 30, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 4, 0))
    task = entries(sched, "2026-11-01", "2026-11-01")[0]
    assert task["status"] == "pending"
    clock.set(at(2026, 11, 1, 7, 0))
    assert entries(sched, "2026-11-01", "2026-11-01")[0]["status"] == "missed"
    # A new rule with a later effective time re-opens the unclaimed occurrence.
    sched.submit_rule("S1", "TEMP", [7], 1, 30, 600, date(2026, 11, 1))
    # Wait: deadline = 05:30 + 600m = 15:30Z, so it is pending again.
    assert entries(sched, "2026-11-01", "2026-11-01")[0]["status"] == "pending"
    claim = sched.claim("S1", "r1")
    assert claim["claim"] is not None

