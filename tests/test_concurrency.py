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
