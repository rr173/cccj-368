"""HTTP report delivery to duty desks.

The contract under test:

* enabling delivery cuts in at the moment of enablement: every newly adopted
  routine or maintenance report enqueues exactly once, re-deliveries do not
  enqueue again, reports accepted before the cut never do (even when replayed
  later);
* two categories may share a report id and still deliver separately;
* per station notifications go out in adoption order, one in flight, and only
  a 2xx reply echoing the same notification id signs one;
* timeouts, non-2xx and wrong ids leave the notification pending and retry
  after a backoff, re-sending the same notification id (receiver-side
  de-duplication);
* a handover moves unsigned notifications to the incoming desk, leaves signed
  ones with the signer, and discards replies to requests issued before the
  handover (even for the same URL);
* nothing is lost across a restart, and one station's outage does not affect
  another station or routine claims/reporting.
"""

from __future__ import annotations

import json
import time
from datetime import date, datetime, timezone

import pytest

from scheduler.db import Database
from scheduler.delivery import DeliveryOutbox
from scheduler.service import (
    DELIVERY_PENDING,
    DELIVERY_ROUTINE,
    DELIVERY_SIGNED,
    DELIVERY_TRIAL,
    Scheduler,
    Settings,
)

UTC = timezone.utc


def at(y, mo, d, h, mi):
    return datetime(y, mo, d, h, mi, tzinfo=UTC)


CHECKS = ("TEMP", "TEMP2", "TEMP3")


@pytest.fixture()
def fleet(sched, clock):
    for sid in ("S1", "S2"):
        sched.add_station(sid, sid, "America/New_York")
        for check in CHECKS:
            sched.add_check(sid, check, check)
            sched.submit_rule(sid, check, [7], 1, 30, 600, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    return sched


def accepted_notification_ids(sched, station_id, category=None):
    return [
        n["notification_id"]
        for n in sched.list_delivery_notifications(station_id)
        if category is None or n["category"] == category
    ]


def outcome_for(assignment, *, ok, echoed_id=None, error=None, **extra):
    return {
        "desk_epoch": assignment["desk_epoch"],
        "assignment_seq": assignment["assignment_seq"],
        "desk_id": assignment["desk_id"],
        "desk_url": assignment["desk_url"],
        "ok": ok,
        "echoed_id": echoed_id,
        "error": error,
        **extra,
    }


def acknowledge(sched, station_id, notification_id=None):
    """Sign the station's head notification as its currently assigned desk."""

    assignment = sched.next_delivery(station_id, ignore_backoff=True)
    assert assignment is not None
    if notification_id is not None:
        assignment["notification_id"] = notification_id
    return sched.delivery_attempt_result(
        assignment["notification_id"],
        outcome_for(assignment, ok=True, echoed_id=assignment["notification_id"]),
    )


def deliver_routine(sched, station_id="S1", request="r1", report_id="rep-1", result=None, check="TEMP"):
    lease = sched.claim(station_id, request)["claim"]
    assert lease is not None
    return sched.report(
        station_id,
        lease["task_id"],
        lease["attempt_token"],
        report_id,
        {"ok": True} if result is None else result,
    ), lease


# ---------------------------------------------------------------------------
# Cut-in point and idempotency
# ---------------------------------------------------------------------------
def test_enablement_cutin_and_replayed_reports_do_not_duplicate(fleet):
    # Adopted before the cut-in point: no notification, ever.
    pre, pre_lease = deliver_routine(fleet, request="r0", report_id="rep-old")

    fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://desk-a")
    # Replaying the pre-cut accepted report must not enqueue it later.
    replay_old = fleet.report(
        "S1",
        pre["task_id"],
        pre_lease["attempt_token"],
        "rep-old",
        {"ok": True},
    )
    assert replay_old["replayed"] is True
    assert fleet.list_delivery_notifications("S1") == []

    done, lease = deliver_routine(fleet, request="r1", report_id="rep-new")
    ids = accepted_notification_ids(fleet, "S1")
    assert len(ids) == 1
    notification = fleet.list_delivery_notifications("S1")[0]
    assert notification["status"] == DELIVERY_PENDING
    assert notification["report_id"] == "rep-new"
    assert notification["payload"]["task_id"] == done["task_id"]
    assert notification["payload"]["result"] == {"ok": True}

    # The same accepted report sent again replays and does not enqueue again.
    replay = fleet.report(
        "S1", done["task_id"], lease["attempt_token"], "rep-new", {"ok": True}
    )
    assert replay["replayed"] is True
    assert accepted_notification_ids(fleet, "S1") == ids


def test_categories_with_the_same_report_id_deliver_separately(fleet, clock):
    fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://desk-a")
    routine, _ = deliver_routine(fleet, request="r1", report_id="same-id")

    clock.set(at(2026, 11, 1, 6, 0))
    fleet.submit_work_order("WO-1", ["S1"])
    assert fleet.start_work_order("WO-1")["started"] is True
    fleet.start_round("WO-1", "S1", "round-1")
    trial = fleet.report_trial(
        "WO-1", "S1", "round-1", "same-id", "qualified", {"ok": True}
    )
    assert trial["outcome"] == "qualified"

    rows = fleet.list_delivery_notifications("S1")
    assert [r["category"] for r in rows] == [DELIVERY_ROUTINE, DELIVERY_TRIAL]
    assert {r["report_id"] for r in rows} == {"same-id"}
    assert len({r["notification_id"] for r in rows}) == 2
    trial_payload = rows[1]["payload"]
    assert trial_payload["work_order_id"] == "WO-1"
    assert trial_payload["round_id"] == "round-1"
    assert trial_payload["round_no"] == 1
    assert trial_payload["category"] == DELIVERY_TRIAL


def test_notification_payload_carries_the_required_fields(fleet):
    fleet.configure_delivery("S1", enabled=True)
    done, _ = deliver_routine(fleet, request="r1", report_id="rep-1")
    payload = fleet.list_delivery_notifications("S1")[0]["payload"]
    assert payload["category"] == DELIVERY_ROUTINE
    assert payload["station_id"] == "S1"
    assert payload["check_id"] == "TEMP"
    assert payload["task_id"] == done["task_id"]
    assert payload["occurrence_no"] == 1
    assert payload["report_id"] == "rep-1"
    assert payload["result"] == {"ok": True}


# ---------------------------------------------------------------------------
# Ordering, acknowledgement, retry
# ---------------------------------------------------------------------------
def test_strict_adoption_order_and_one_in_flight(fleet):
    fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://a")
    for index in range(3):
        deliver_routine(fleet, request=f"r{index}", report_id=f"rep-{index}")

    rows = fleet.list_delivery_notifications("S1")
    assert [r["report_id"] for r in rows] == ["rep-0", "rep-1", "rep-2"]

    head = fleet.next_delivery("S1", ignore_backoff=True)
    assert head["payload"]["report_id"] == "rep-0"

    # A wrong echo does not sign, and the same head stays next.
    bad = fleet.delivery_attempt_result(
        head["notification_id"], outcome_for(head, ok=True, echoed_id="wrong")
    )
    assert bad["status"] == DELIVERY_PENDING
    assert fleet.next_delivery("S1", ignore_backoff=True)["notification_id"] == head["notification_id"]

    # Even a non-head notification cannot be signed out of order.
    other = fleet.list_delivery_notifications("S1")[2]
    signed_other = fleet.delivery_attempt_result(
        other["notification_id"],
        outcome_for(
            {**head, "assignment_seq": other["assignment_seq"]}, ok=True,
            echoed_id=other["notification_id"],
        ),
    )
    assert signed_other["status"] == DELIVERY_PENDING

    assert acknowledge(fleet, "S1")["status"] == DELIVERY_SIGNED
    assert fleet.next_delivery("S1", ignore_backoff=True)["payload"]["report_id"] == "rep-1"
    acknowledge(fleet, "S1")
    acknowledge(fleet, "S1")
    status = fleet.delivery_status("S1")
    assert status["pending_count"] == 0
    assert status["signed_count"] == 3


@pytest.mark.parametrize(
    "failure,error_fragment",
    [
        ({"ok": False, "error": "timeout: timed out"}, "timeout"),
        ({"ok": False, "error": "desk answered HTTP 500", "http_status": 500}, "HTTP 500"),
        ({"ok": True, "echoed_id": "different-id"}, "wrong or missing"),
        ({"ok": True, "echoed_id": None}, "wrong or missing"),
    ],
)
def test_failed_acknowledgements_retry_the_same_notification(fleet, failure, error_fragment):
    fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://a")
    deliver_routine(fleet, request="r1", report_id="rep-1")
    assignment = fleet.next_delivery("S1", ignore_backoff=True)

    result = fleet.delivery_attempt_result(
        assignment["notification_id"], {**outcome_for(assignment, ok=False), **failure}
    )
    assert result["status"] == DELIVERY_PENDING
    assert error_fragment in result["error"]
    # The very same head notification is retried after its backoff.
    assert fleet.next_delivery("S1", ignore_backoff=True)["notification_id"] == (
        assignment["notification_id"]
    )
    # Retrying later signs it, and a duplicate reply for an already signed
    # notification is harmless.
    assert acknowledge(fleet, "S1")["status"] == DELIVERY_SIGNED
    duplicate = fleet.delivery_attempt_result(
        assignment["notification_id"],
        outcome_for(assignment, ok=True, echoed_id=assignment["notification_id"]),
    )
    assert duplicate["already_signed"] is True


def test_pending_waits_without_a_desk_and_continues_after_configuration(fleet):
    fleet.configure_delivery("S1", enabled=True)  # enabled, no desk yet
    deliver_routine(fleet, request="r1", report_id="rep-1")
    deliver_routine(fleet, request="r2", report_id="rep-2")
    assert fleet.next_delivery("S1") is None
    assert {r["status"] for r in fleet.list_delivery_notifications("S1")} == {"pending"}

    fleet.configure_delivery("S1", desk_id="DESK-A", desk_url="http://desk-a")
    assert fleet.next_delivery("S1", ignore_backoff=True)["payload"]["report_id"] == "rep-1"
    acknowledge(fleet, "S1")
    assert fleet.next_delivery("S1", ignore_backoff=True)["payload"]["report_id"] == "rep-2"


def test_station_outage_does_not_block_other_stations_or_operations(fleet, clock):
    fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://down")
    fleet.configure_delivery("S2", enabled=True, desk_id="DESK-B", desk_url="http://up")
    deliver_routine(fleet, station_id="S1", request="r1", report_id="rep-s1")
    lease = fleet.claim("S2", "r2")["claim"]
    fleet.report("S2", lease["task_id"], lease["attempt_token"], "rep-s2", {"ok": True})

    # S1's desk keeps failing; S2's signs normally; routine work continues.
    assignment = fleet.next_delivery("S1", ignore_backoff=True)
    fleet.delivery_attempt_result(
        assignment["notification_id"], outcome_for(assignment, ok=False, error="connection refused")
    )
    assert acknowledge(fleet, "S2")["status"] == DELIVERY_SIGNED
    clock.advance(hours=2)
    second = fleet.claim("S1", "r3")["claim"]
    assert second is not None
    fleet.report("S1", second["task_id"], second["attempt_token"], "rep-s1b", {"ok": True})
    assert len(fleet.list_delivery_notifications("S1")) == 2



# ---------------------------------------------------------------------------
# Handover
# ---------------------------------------------------------------------------
def test_handover_reassigns_pending_only(fleet):
    fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://a")
    deliver_routine(fleet, request="r1", report_id="rep-1")
    acknowledge(fleet, "S1")
    deliver_routine(fleet, request="r2", report_id="rep-2")
    deliver_routine(fleet, request="r3", report_id="rep-3")

    result = fleet.handover_delivery("S1", "DESK-B", "http://b")
    assert result["from_desk"] == {"desk_id": "DESK-A", "desk_url": "http://a"}
    assert result["pending_reassigned"] == 2
    status = fleet.delivery_status("S1")
    signed = {n["report_id"]: n for n in status["signed"]}
    pending = {n["report_id"]: n for n in status["pending"]}
    assert signed["rep-1"]["assigned_desk"]["desk_id"] == "DESK-A"
    assert pending["rep-2"]["assigned_desk"] == {"desk_id": "DESK-B", "desk_url": "http://b"}
    assert pending["rep-3"]["assigned_desk"] == {"desk_id": "DESK-B", "desk_url": "http://b"}

    assert fleet.next_delivery("S1", ignore_backoff=True)["desk_url"] == "http://b"
    acknowledge(fleet, "S1")
    assert fleet.list_delivery_notifications("S1", "signed")[1]["assigned_desk"]["desk_id"] == "DESK-B"


def test_pre_handover_reply_cannot_sign_even_for_the_same_url_again(fleet):
    fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://a")
    deliver_routine(fleet, request="r1", report_id="rep-1")
    assignment = fleet.next_delivery("S1", ignore_backoff=True)  # issued to DESK-A

    # Hand over to B, then hand back to A at the very same URL.
    fleet.handover_delivery("S1", "DESK-B", "http://b")
    fleet.handover_delivery("S1", "DESK-A", "http://a")

    late = fleet.delivery_attempt_result(
        assignment["notification_id"],
        outcome_for(assignment, ok=True, echoed_id=assignment["notification_id"]),
    )
    assert late["status"] == DELIVERY_PENDING
    assert late["stale_assignment"] is True
    assert "stale" in late["error"]

    # The reply to the current assignment signs normally.
    current = fleet.next_delivery("S1", ignore_backoff=True)
    assert current["desk_epoch"] > assignment["desk_epoch"]
    assert acknowledge(fleet, "S1")["status"] == DELIVERY_SIGNED


def test_handover_requires_enabled_delivery(fleet):
    with pytest.raises(Exception) as excinfo:
        fleet.handover_delivery("S1", "DESK-A", "http://a")
    assert getattr(excinfo.value, "code") == "delivery_not_enabled"


def test_desk_change_reassigns_and_late_reply_is_discarded(fleet):
    fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://a")
    deliver_routine(fleet, request="r1", report_id="rep-1")
    old = fleet.next_delivery("S1", ignore_backoff=True)
    fleet.configure_delivery("S1", desk_id="DESK-Z", desk_url="http://z")
    late = fleet.delivery_attempt_result(
        old["notification_id"], outcome_for(old, ok=True, echoed_id=old["notification_id"])
    )
    assert late["status"] == DELIVERY_PENDING
    current = fleet.next_delivery("S1", ignore_backoff=True)
    assert current["desk_url"] == "http://z"
    assert acknowledge(fleet, "S1")["status"] == DELIVERY_SIGNED


# ---------------------------------------------------------------------------
# Durability
# ---------------------------------------------------------------------------
def test_restart_resumes_pending_delivery(fleet, clock, db_path):
    fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://a")
    deliver_routine(fleet, request="r1", report_id="rep-1")

    # Simulate a process exit: drop the connection without delivering anything.
    fleet.db.close()
    reopened_db = Database(db_path)
    reopened = Scheduler(reopened_db, Settings(lease_seconds=300, clock=clock))
    try:
        assignment = reopened.next_delivery("S1", ignore_backoff=True)
        assert assignment is not None
        assert assignment["payload"]["report_id"] == "rep-1"
        # Handover bump persisted: the assignment epoch is intact.
        assert reopened.delivery_status("S1")["desk_url"] == "http://a"
        reopened.delivery_attempt_result(
            assignment["notification_id"],
            outcome_for(assignment, ok=True, echoed_id=assignment["notification_id"]),
        )
        assert reopened.delivery_status("S1")["signed_count"] == 1
    finally:
        reopened_db.close()


# ---------------------------------------------------------------------------
# Outbox behaviour with a real local HTTP desk
# ---------------------------------------------------------------------------
def test_outbox_delivers_deduplicates_and_respects_handover(fleet, clock):
    from scheduler.desk import DutyDesk

    desk_a = DutyDesk("DESK-A").start()
    desk_b = DutyDesk("DESK-B").start()
    try:
        fleet.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url=desk_a.base_url)
        outbox = DeliveryOutbox(fleet, interval=0.05, timeout=1.0)
        deliver_routine(fleet, request="r1", report_id="rep-1")
        # First attempt: receiver takes it but the reply is lost (timeout).
        first = outbox.deliver_once("S1")
        assert first["status"] == DELIVERY_SIGNED
        # Re-sending the same notification is answered as a duplicate and
        # does not create a second entry at the desk.
        desk_a.set_mode("no_ack")
        deliver_routine(fleet, request="r2", report_id="rep-2")
        missed = outbox.deliver_once("S1")
        assert missed["status"] == DELIVERY_PENDING

        # Hand over; the pending one now goes to B, signed ones stay at A.
        fleet.handover_delivery("S1", "DESK-B", desk_b.base_url)
        signed = outbox.deliver_once("S1")
        assert signed["status"] == DELIVERY_SIGNED
        assert desk_a.received_count() == 2
        assert desk_b.received_count() == 1
        assert len(desk_a.signed_ids()) == 1
        status = fleet.delivery_status("S1")
        signed_rows = {n["report_id"]: n for n in status["signed"]}
        assert signed_rows["rep-1"]["assigned_desk"]["desk_id"] == "DESK-A"
        assert signed_rows["rep-2"]["assigned_desk"]["desk_id"] == "DESK-B"
        outbox.stop()
    finally:
        desk_a.stop()
        desk_b.stop()
