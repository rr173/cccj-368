"""Concurrency: serialize claims, reports and rule edits."""

from __future__ import annotations

import sys
import threading
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "_vendor_libs"))

from scheduler.db import Database  # noqa: E402
from scheduler.service import Scheduler, Settings  # noqa: E402

UTC = timezone.utc


def test_concurrent_claims_hand_out_disjoint_tasks(db_path):
    """Many executors race; each task is granted exactly once per attempt."""

    database = Database(db_path)
    clock = lambda: datetime(2026, 11, 1, 9, 0, tzinfo=UTC)  # noqa: E731
    scheduler = Scheduler(database, Settings(lease_seconds=600, clock=clock))
    scheduler.add_station("S1", "Arctic", "America/New_York")
    for i in range(8):
        scheduler.add_check("S1", f"C{i}", f"Check {i}")
        scheduler.submit_rule("S1", f"C{i}", [7], 1, 30, 600, date(2026, 11, 1))

    results: list = []
    lock = threading.Lock()
    barrier = threading.Barrier(8)

    def worker(index: int) -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        result = local.claim("S1", f"req-{index}", executor_id=f"exec-{index}")
        with lock:
            results.append(result["claim"])

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    task_ids = [r["task_id"] for r in results if r is not None]
    # Serialized: exactly one claim succeeds while the lease keeps the station's
    # single device busy; the rest correctly get nothing.
    assert len(task_ids) == 1
    assert len(set(task_ids)) == len(task_ids)
    database.close()


def test_concurrent_rule_submissions_leave_consistent_state(db_path):
    database = Database(db_path)
    clock = lambda: datetime(2026, 11, 1, 4, 0, tzinfo=UTC)  # noqa: E731
    scheduler = Scheduler(database, Settings(clock=clock))
    scheduler.add_station("S1", "Arctic", "America/New_York")
    scheduler.add_check("S1", "TEMP", "Thermometer")

    barrier = threading.Barrier(6)
    errors: list = []

    def worker(index: int) -> None:
        local = Scheduler(Database(db_path), Settings(clock=clock))
        barrier.wait()
        try:
            local.submit_rule(
                "S1", "TEMP", [7], 1, 30, 60 + index, date(2026, 11, 1)
            )
        except Exception as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    rules = scheduler.list_rules("S1", "TEMP")
    assert len(rules) == 6
    # Exactly one occurrence per slot; both slots exist because 01:30 is repeated.
    ledger = scheduler.ledger("S1", date(2026, 11, 1), date(2026, 11, 1))
    assert [e["occurrence_no"] for e in ledger["entries"]] == [1, 2]
    database.close()


def test_reports_race_and_only_one_wins(db_path):
    database = Database(db_path)
    clock = lambda: datetime(2026, 11, 1, 5, 30, tzinfo=UTC)  # noqa: E731
    scheduler = Scheduler(database, Settings(lease_seconds=600, clock=clock))
    scheduler.add_station("S1", "Arctic", "America/New_York")
    scheduler.add_check("S1", "TEMP", "Thermometer")
    scheduler.submit_rule("S1", "TEMP", [7], 1, 30, 600, date(2026, 11, 1))
    claim = scheduler.claim("S1", "req-1")["claim"]

    barrier = threading.Barrier(4)
    outcomes: list = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        try:
            outcome = local.report(
                "S1", claim["task_id"], claim["attempt_token"], f"rep-{index}", {"n": index}
            )
            entry = ("ok", outcome["report_id"])
        except Exception as exc:
            entry = ("err", getattr(exc, "code", str(exc)))
        with lock:
            outcomes.append(entry)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    accepted = [o for o in outcomes if o[0] == "ok"]
    rejected = [o for o in outcomes if o[0] == "err"]
    assert len(accepted) == 1
    assert len(rejected) == 3
    database.close()


def test_concurrent_work_order_submission_is_idempotent(db_path):
    """Many duty officers submit the same order at once: one row, same result."""

    database = Database(db_path)
    clock = lambda: datetime(2026, 11, 1, 5, 30, tzinfo=UTC)  # noqa: E731
    scheduler = Scheduler(database, Settings(lease_seconds=600, clock=clock))
    for sid in ("S1", "S2"):
        scheduler.add_station(sid, sid, "America/New_York")

    barrier = threading.Barrier(6)
    results: list = []
    errors: list = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        try:
            outcome = local.submit_work_order("WO-1", ["S1", "S2"])
            entry = ("ok", outcome["replayed"])
        except Exception as exc:  # pragma: no cover - surfaced below
            entry = ("err", getattr(exc, "code", str(exc)))
        with lock:
            results.append(entry)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert all(r[0] == "ok" for r in results)
    assert sorted(r[1] for r in results) == [False, True, True, True, True, True]
    assert len(scheduler.list_work_orders()) == 1
    database.close()


def test_concurrent_start_never_grants_partially(db_path):
    """One start succeeds atomically; competing starts see the started order."""

    database = Database(db_path)
    clock = lambda: datetime(2026, 11, 1, 5, 30, tzinfo=UTC)  # noqa: E731
    scheduler = Scheduler(database, Settings(lease_seconds=600, clock=clock))
    for sid in ("S1", "S2", "S3"):
        scheduler.add_station(sid, sid, "America/New_York")
        scheduler.add_check(sid, "TEMP", "T")
        scheduler.submit_rule(sid, "TEMP", [7], 1, 30, 600, date(2026, 11, 1))
    scheduler.submit_work_order("WO-1", ["S1", "S2", "S3"])

    barrier = threading.Barrier(6)
    results: list = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        outcome = local.start_work_order("WO-1")
        with lock:
            results.append(outcome)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert all(r["started"] is True for r in results)
    order = scheduler.get_work_order("WO-1")
    assert order["status"] == "started"
    assert 'stations_detail' in order
    assert all(s["returned"] is False for s in order["stations_detail"])
    # Every station's dispatch is held from the single start instant.
    for sid in ("S1", "S2", "S3"):
        assert scheduler.claim(sid, f"after-{sid}")["claim"] is None
    database.close()


def test_claims_and_submission_race_leave_no_claim_after_hold(db_path):
    """A claim that wins the transaction before submission still holds its lease;
    every claim serialized after the submission is refused."""

    database = Database(db_path)
    clock = lambda: datetime(2026, 11, 1, 5, 30, tzinfo=UTC)  # noqa: E731
    scheduler = Scheduler(database, Settings(lease_seconds=600, clock=clock))
    scheduler.add_station("S1", "S1", "America/New_York")
    for i in range(6):
        scheduler.add_check("S1", f"C{i}", f"Check {i}")
        scheduler.submit_rule("S1", f"C{i}", [7], 1, 30, 600, date(2026, 11, 1))

    barrier = threading.Barrier(2)
    claims: list = []
    lock = threading.Lock()

    def claimer() -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        outcome = local.claim("S1", "race-claim", executor_id="dev")
        with lock:
            claims.append(outcome["claim"])

    def submitter() -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        local.submit_work_order("WO-RACE", ["S1"])

    threads = [threading.Thread(target=claimer), threading.Thread(target=submitter)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    # Whatever the order, the station is held now and no further claim succeeds.
    assert scheduler.dispatch_hold("S1")["routine_dispatch_paused"] is True
    assert scheduler.claim("S1", "post-race")["claim"] is None
    if claims[0] is not None:
        # A claim that beat the submission keeps a valid routine lease, which is
        # exactly what makes a start wait.
        started = scheduler.start_work_order("WO-RACE")
        assert started["started"] is False
    database.close()


def test_concurrent_trial_reports_accept_exactly_one(db_path):
    database = Database(db_path)
    clock = lambda: datetime(2026, 11, 1, 5, 30, tzinfo=UTC)  # noqa: E731
    scheduler = Scheduler(database, Settings(lease_seconds=600, clock=clock))
    scheduler.add_station("S1", "S1", "America/New_York")
    scheduler.submit_work_order("WO-1", ["S1"])
    scheduler.start_work_order("WO-1")
    scheduler.start_round("WO-1", "S1", "round-1")

    barrier = threading.Barrier(4)
    outcomes: list = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        try:
            local.report_trial(
                "WO-1", "S1", "round-1", f"trial-{index}", "qualified", {"n": index}
            )
            entry = ("ok", index)
        except Exception as exc:
            entry = ("err", getattr(exc, "code", str(exc)))
        with lock:
            outcomes.append(entry)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    accepted = [o for o in outcomes if o[0] == "ok"]
    assert len(accepted) == 1
    order = scheduler.get_work_order("WO-1")
    assert order["status"] == "completed"
    assert len(scheduler.list_trial_reports("WO-1")) == 1
    database.close()


def test_sign_handover_and_new_report_race_stays_explainable(db_path):
    """Signing, handing over and accepting a new report concurrently.

    Each is its own BEGIN IMMEDIATE transaction, so there is a single serial
    order.  Whatever that order is, the outcome must be one of the histories:

    * sign-then-handover: the notification is signed by the old desk and stays
      with it; the new report is pending for the incoming desk;
    * handover-then-sign: the signature (issued under the old assignment) is
      discarded, so both notifications are pending for the incoming desk.

    In both cases every pending notification ends up assigned to the incoming
    desk and no signature is ever attributed to the wrong desk.
    """

    database = Database(db_path)
    clock = lambda: datetime(2026, 11, 1, 5, 30, tzinfo=UTC)  # noqa: E731
    scheduler = Scheduler(database, Settings(lease_seconds=600, clock=clock))
    scheduler.add_station("S1", "S1", "America/New_York")
    for check in ("C1", "C2"):
        scheduler.add_check("S1", check, check)
        scheduler.submit_rule("S1", check, [7], 1, 30, 600, date(2026, 11, 1))
    scheduler.configure_delivery("S1", enabled=True, desk_id="DESK-A", desk_url="http://a")

    first = scheduler.claim("S1", "req-1")["claim"]
    scheduler.report("S1", first["task_id"], first["attempt_token"], "rep-1", {"ok": True})
    assignment = scheduler.next_delivery("S1", ignore_backoff=True)

    barrier = threading.Barrier(3)
    results: dict = {}
    lock = threading.Lock()

    def signer() -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        outcome = local.delivery_attempt_result(
            assignment["notification_id"],
            {
                "desk_epoch": assignment["desk_epoch"],
                "assignment_seq": assignment["assignment_seq"],
                "desk_id": assignment["desk_id"],
                "desk_url": assignment["desk_url"],
                "ok": True,
                "echoed_id": assignment["notification_id"],
            },
        )
        with lock:
            results["sign"] = outcome

    def hander() -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        outcome = local.handover_delivery("S1", "DESK-B", "http://b")
        with lock:
            results["handover"] = outcome

    def reporter() -> None:
        local = Scheduler(Database(db_path), Settings(lease_seconds=600, clock=clock))
        barrier.wait()
        second = local.claim("S1", "req-2")["claim"]
        if second is not None:
            local.report(
                "S1", second["task_id"], second["attempt_token"], "rep-2", {"ok": True}
            )
        with lock:
            results["report"] = second

    threads = [threading.Thread(target=signer), threading.Thread(target=hander),
               threading.Thread(target=reporter)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    signed = scheduler.list_delivery_notifications("S1", "signed")
    pending = scheduler.list_delivery_notifications("S1", "pending")
    # A signature is only ever attributed to the desk that was assigned when it
    # was issued.  DESK-A signed before the handover, or it was discarded.
    assert all(n["assigned_desk"]["desk_id"] == "DESK-A" for n in signed)
    assert {n["report_id"] for n in pending} | {n["report_id"] for n in signed} == {
        "rep-1", *({"rep-2"} if results["report"] else set())
    }
    # Whoever they are, unsigned work now belongs to the incoming desk.
    for notification in pending:
        assert notification["assigned_desk"]["desk_id"] == "DESK-B"
    assert scheduler.delivery_status("S1")["desk_id"] == "DESK-B"
    database.close()
