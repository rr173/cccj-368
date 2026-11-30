#!/usr/bin/env python3
"""Re-runnable demo: a clock roll-back day, two separate dispatches, a rule
change while an executor is offline, and reclaiming the original task.

Everything is driven over real HTTP against an in-process uvicorn server.  The
clock is simulated (POST /api/clock), so the demo runs at any real-world date
and never waits for an actual DST transition.

Scenario (America/New_York, 2026-11-01: 02:00 EDT -> 01:00 EST):

  * One self-check is scheduled at 01:30 local, duration 180 minutes.
    The local time occurs twice, so the service dispatches two tasks:
      occurrence #1 at 05:30Z and occurrence #2 at 06:30Z.
  * At 05:30Z executor "exec-a" claims occurrence #1 and completes it.
  * At 06:30Z executor "exec-b" claims occurrence #2, then drops offline
    without reporting.
  * While it is offline the duty officer submits a new rule version (01:15
    local, 90 minute deadline, effective that same local date).
  * Occurrence #2 was already claimed, so it keeps its original 06:30Z start,
    09:30Z deadline and execution record.
  * After exec-b's lease expires, exec-c reclaims the *same task* (same task id,
    new attempt/token).  exec-b's stale token is rejected.  exec-c's report is
    accepted and shows up in the execution ledger as the accepted report.

Additionally an unclaimed check (WIND) demonstrates that unclaimed occurrences
do follow the new rule, while the claimed one does not.
"""

from __future__ import annotations

import json
import socket
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
import uvicorn

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "_vendor_libs"))

from scheduler.api import create_app  # noqa: E402
from scheduler.clock import AdjustableClock  # noqa: E402
from scheduler.db import Database  # noqa: E402
from scheduler.executor import Executor  # noqa: E402

LINE = "-" * 78


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Service:
    """A short-lived uvicorn server on a temporary database."""

    def __init__(self, workdir: Path):
        self.db_path = workdir / "demo.sqlite3"
        self.port = free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.clock = AdjustableClock(Database(str(self.db_path)))
        self.app = create_app(
            db_path=str(self.db_path), lease_seconds=120, clock=self.clock
        )
        config = uvicorn.Config(
            self.app, host="127.0.0.1", port=self.port, log_level="warning"
        )
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def __enter__(self) -> "Service":
        self.thread.start()
        deadline = time.time() + 15
        while not self.server.started:
            if time.time() > deadline:
                raise RuntimeError("server did not start")
            time.sleep(0.02)
        self.client = httpx.Client(base_url=self.base_url, timeout=10)
        return self

    def __exit__(self, *exc) -> None:
        self.client.close()
        self.server.should_exit = True
        self.thread.join(timeout=10)

    # -- helpers ---------------------------------------------------------
    def set_clock(self, iso: str) -> str:
        response = self.client.post("/api/clock", json={"now": iso, "freeze": True})
        response.raise_for_status()
        return response.json()["now"]

    def station(self, station_id: str, tz: str, name: str) -> None:
        response = self.client.post(
            "/api/stations",
            json={"station_id": station_id, "name": name, "timezone": tz},
        )
        response.raise_for_status()

    def check(self, station_id: str, check_id: str, name: str) -> None:
        response = self.client.post(
            f"/api/stations/{station_id}/checks",
            json={"check_id": check_id, "name": name},
        )
        response.raise_for_status()

    def rule(
        self,
        station_id: str,
        check_id: str,
        weekdays: list[int],
        local_time: str,
        duration_minutes: int,
        effective_local_date: str,
    ) -> dict:
        hour, minute = (int(part) for part in local_time.split(":"))
        response = self.client.post(
            f"/api/stations/{station_id}/checks/{check_id}/rules",
            json={
                "weekdays": weekdays,
                "local_hour": hour,
                "local_minute": minute,
                "duration_minutes": duration_minutes,
                "effective_local_date": effective_local_date,
            },
        )
        response.raise_for_status()
        return response.json()

    def ledger(self, station_id: str, start: str, end: str) -> list[dict]:
        response = self.client.get(
            f"/api/stations/{station_id}/ledger",
            params={"start_date": start, "end_date": end},
        )
        response.raise_for_status()
        return response.json()["entries"]


def show_ledger(entries: list[dict], title: str) -> None:
    print(f"\n{title}")
    print(LINE)
    print(
        f"{'check':8} {'local date':11} {'#':>2} {'local':6} "
        f"{'agreed UTC':22} {'deadline UTC':22} {'status':10} task"
    )
    for entry in entries:
        accepted = entry.get("accepted_report")
        note = ""
        if accepted:
            note = f"  accepted report {accepted['report_id']} -> {json.dumps(accepted['result'])}"
        if entry.get("waiting_for_reclaim"):
            note += "  (lease expired, waiting for reclaim)"
        if entry.get("detached_from_current_rule"):
            note += "  (kept from an earlier rule version)"
        print(
            f"{entry['check_id']:8} {entry['local_date']:11} "
            f"{entry['occurrence_no']:>2} {entry['local_wall_time']:6} "
            f"{str(entry['agreed_utc_time']):22} {str(entry['deadline_utc']):22} "
            f"{entry['status']:10} {entry['task_id']}{note}"
        )
    print(LINE)


def main() -> None:
    workdir = Path(__file__).resolve().parent
    db_file = workdir / "demo.sqlite3"
    for suffix in ("", "-wal", "-shm"):
        Path(str(db_file) + suffix).unlink(missing_ok=True)

    with Service(workdir) as service:
        print("Starting simulated station: NORD-1 (America/New_York)")
        service.set_clock("2026-11-01T04:00:00Z")  # 00:00 EDT
        service.station("NORD-1", "America/New_York", "Nordic station 1")
        service.check("NORD-1", "TEMP", "Thermometer self-check")
        service.check("NORD-1", "WIND", "Anemometer self-check")
        service.rule("NORD-1", "TEMP", [7], "01:30", 180, "2026-11-01")
        service.rule("NORD-1", "WIND", [7], "03:00", 180, "2026-11-01")
        show_ledger(
            service.ledger("NORD-1", "2026-11-01", "2026-11-01"),
            "Step 1  Plan for the roll-back date: 01:30 local occurs twice; WIND at 03:00 once",
        )

        # --- occurrence #1: claimed and completed ------------------------
        service.set_clock("2026-11-01T05:30:00Z")
        exec_a = Executor(service.base_url, "NORD-1", "exec-a")
        task_a = exec_a.claim("claim-a-1")
        assert task_a is not None and task_a.occurrence_no == 1
        print(
            f"\nStep 2  exec-a claimed occurrence #{task_a.occurrence_no} "
            f"({task_a.agreed_utc_time}), task {task_a.task_id}, lease until {task_a.lease_until}"
        )
        result_a = exec_a.report(task_a, {"temperature_c": -12.5}, report_id="report-a-1")
        print(f"        exec-a reported {result_a['result']} -> {result_a['status']}")
        exec_a.close()

        # --- occurrence #2: claimed, executor drops ----------------------
        service.set_clock("2026-11-01T06:30:00Z")
        exec_b = Executor(service.base_url, "NORD-1", "exec-b")
        task_b = exec_b.claim("claim-b-1")
        assert task_b is not None and task_b.occurrence_no == 2
        print(
            f"\nStep 3  exec-b claimed occurrence #{task_b.occurrence_no} "
            f"({task_b.agreed_utc_time}), task {task_b.task_id}, lease until {task_b.lease_until}"
        )
        print("        ... exec-b drops off the network without reporting ...")
        show_ledger(
            service.ledger("NORD-1", "2026-11-01", "2026-11-01"),
            "        Ledger: occurrence #2 is claimed, no report yet",
        )

        # --- rule change while exec-b is offline ------------------------
        service.set_clock("2026-11-01T06:35:00Z")
        new_rule = service.rule("NORD-1", "TEMP", [7], "01:15", 90, "2026-11-01")
        service.rule("NORD-1", "WIND", [7], "03:15", 90, "2026-11-01")
        print(
            f"\nStep 4  Duty officer submits rule {new_rule['rule_id']} at "
            f"{new_rule['local_time']} local, duration {new_rule['duration_minutes']} min"
        )
        show_ledger(
            service.ledger("NORD-1", "2026-11-01", "2026-11-01"),
            "        Claimed tasks keep 05:30Z/06:30Z and their old deadlines; "
            "unclaimed WIND moves",
        )

        # --- exec-b's lease expires; exec-c reclaims --------------------
        service.set_clock("2026-11-01T06:36:00Z")  # 120 s lease expired, before deadline
        exec_c = Executor(service.base_url, "NORD-1", "exec-c")
        reclaimed = exec_c.claim("claim-c-1")
        assert reclaimed is not None
        assert reclaimed.task_id == task_b.task_id, "reclaim must reuse the task"
        assert reclaimed.attempt_no == 2 and reclaimed.attempt_token != task_b.attempt_token
        print(
            f"\nStep 5  exec-c reclaimed task {reclaimed.task_id} (attempt {reclaimed.attempt_no}) "
            f"with a new token; agreed UTC {reclaimed.agreed_utc_time}, "
            f"deadline {reclaimed.deadline_utc}"
        )

        # The stale token is refused.
        stale = service.client.post(
            f"/api/stations/NORD-1/tasks/{task_b.task_id}/reports",
            json={
                "attempt_token": task_b.attempt_token,
                "report_id": "report-b-1",
                "result": {"temperature_c": -99},
            },
        )
        print(
            f"        stale exec-b token -> HTTP {stale.status_code} "
            f"{stale.json()['error']['code']}"
        )
        assert stale.status_code == 409

        final = exec_c.report(
            reclaimed, {"temperature_c": -13.0, "reclaimed": True}, report_id="report-c-1"
        )
        print(f"        exec-c reported {final['result']} -> {final['status']}")
        exec_c.close()

        show_ledger(
            service.ledger("NORD-1", "2026-11-01", "2026-11-01"),
            "Step 6  Final ledger for 2026-11-01",
        )

        # Restart safety: fresh DB handle on the same file sees the same state.
        reopened = Database(str(db_file))
        try:
            with reopened.read() as conn:
                rows = conn.execute(
                    "SELECT task_id, check_id, state, utc_start_us, deadline_us FROM tasks"
                    " ORDER BY local_date, check_id, slot"
                ).fetchall()
            print("\nStep 7  After reopening the database (same file, new handle):")
            for row in rows[:4]:
                start = datetime.fromtimestamp(
                    row["utc_start_us"] / 1_000_000, tz=timezone.utc
                ).isoformat()
                deadline = datetime.fromtimestamp(
                    row["deadline_us"] / 1_000_000, tz=timezone.utc
                ).isoformat()
                print(
                    f"        task {row['task_id']:>2}  {row['check_id']:5} {row['state']:10} "
                    f"start {start}  deadline {deadline}"
                )
            count = conn.execute("SELECT COUNT(*) AS n FROM tasks").fetchone()["n"]
            print(f"        ({count} materialized occurrences in total)")
        finally:
            reopened.close()

        print(
            "\nDone. The two roll-back occurrences were dispatched separately; the "
            "claimed one kept its\noriginal UTC time and deadline through the rule "
            "change and was reclaimed by the same task id."
        )


if __name__ == "__main__":
    main()
