#!/usr/bin/env python3
"""Re-runnable maintenance handover demo.

Several observation stations are taken offline together for service.  The duty
officer files one maintenance work order for the group, waits until the whole
group is ready, starts it, then brings each station back with simulated
trial-run reports.

Everything is driven over real HTTP against an in-process uvicorn server with a
simulated clock.  The demo deletes its own database first, so it can be re-run
at any time and never waits for wall-clock time to pass.

Scenario (all times UTC, stations in America/New_York, 2026-11-01):

  * NORD-1, ALP-2 and DUNE-3 have a due self-check each.
  * NORD-1 has an executor already holding a routine lease.
  * The duty officer submits WO-11 for all three: new routine claims stop at
    once, and an overlapping WO-12 for NORD-1 alone is queued behind it.
  * A first start request is refused: NORD-1's lease is still valid, and no
    station gets a partial maintenance grant.
  * After the lease is reported complete, WO-11 starts in one step; WO-12 still
    waits because WO-11 holds NORD-1.
  * ALP-2 fails its first trial round; a second round is started, which makes
    the first round's unused reports invalid.  The second round qualifies and
    ALP-2 is handed back.
  * NORD-1 and DUNE-3 qualify in their first round.  Once all three are back,
    WO-11 completes and routine dispatch resumes.
  * NORD-1's hand-back released it from WO-11, so the queued WO-12 can now
    start; a waiting order can also be withdrawn instead.
  * Finally the database is reopened to show the work order state persisted.
"""

from __future__ import annotations

import json
import socket
import sys
import threading
import time
from pathlib import Path

import httpx
import uvicorn

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "_vendor_libs"))

from scheduler.api import create_app  # noqa: E402
from scheduler.clock import AdjustableClock  # noqa: E402
from scheduler.db import Database  # noqa: E402

LINE = "-" * 78


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Service:
    """A short-lived uvicorn server on a temporary database."""

    def __init__(self, workdir: Path):
        self.db_path = workdir / "maintenance_demo.sqlite3"
        self.port = free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.clock = AdjustableClock(Database(str(self.db_path)))
        self.app = create_app(
            db_path=str(self.db_path), lease_seconds=120, clock=self.clock
        )
        self.server = uvicorn.Server(
            uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning")
        )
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
    def set_clock(self, iso: str) -> None:
        response = self.client.post("/api/clock", json={"now": iso, "freeze": True})
        response.raise_for_status()

    def station(self, station_id: str) -> None:
        response = self.client.post(
            "/api/stations",
            json={
                "station_id": station_id,
                "name": f"Station {station_id}",
                "timezone": "America/New_York",
            },
        )
        response.raise_for_status()
        response = self.client.post(
            f"/api/stations/{station_id}/checks",
            json={"check_id": "TEMP", "name": "Thermometer self-check"},
        )
        response.raise_for_status()
        response = self.client.post(
            f"/api/stations/{station_id}/checks/TEMP/rules",
            json={
                "weekdays": [7],
                "local_hour": 1,
                "local_minute": 30,
                "duration_minutes": 600,
                "effective_local_date": "2026-11-01",
            },
        )
        response.raise_for_status()

    def claim(self, station_id: str, request_id: str) -> dict | None:
        response = self.client.post(
            f"/api/stations/{station_id}/claims",
            json={"request_id": request_id, "executor_id": "duty-executor"},
        )
        response.raise_for_status()
        return response.json()

    def submit_order(self, work_order_id: str, stations: list[str]) -> dict:
        response = self.client.post(
            "/api/work-orders",
            json={
                "work_order_id": work_order_id,
                "stations": stations,
                "description": "group maintenance",
            },
        )
        response.raise_for_status()
        return response.json()

    def start_order(self, work_order_id: str) -> dict:
        response = self.client.post(f"/api/work-orders/{work_order_id}/start")
        response.raise_for_status()
        return response.json()

    def start_round(self, work_order_id: str, station_id: str, round_id: str) -> dict:
        response = self.client.post(
            f"/api/work-orders/{work_order_id}/stations/{station_id}/rounds",
            json={"round_id": round_id},
        )
        response.raise_for_status()
        return response.json()

    def trial(
        self,
        work_order_id: str,
        station_id: str,
        round_id: str,
        report_id: str,
        outcome: str,
        result: dict,
    ) -> httpx.Response:
        return self.client.post(
            f"/api/work-orders/{work_order_id}/reports",
            json={
                "work_order_id": work_order_id,
                "station_id": station_id,
                "round_id": round_id,
                "report_id": report_id,
                "outcome": outcome,
                "result": result,
            },
        )

    def order(self, work_order_id: str) -> dict:
        response = self.client.get(f"/api/work-orders/{work_order_id}")
        response.raise_for_status()
        return response.json()

    def dispatch(self, station_id: str) -> dict:
        response = self.client.get(f"/api/stations/{station_id}/dispatch")
        response.raise_for_status()
        return response.json()


def show_order(order: dict) -> None:
    print(
        f"        {order['work_order_id']}: {order['status']}  "
        f"stations={order['stations']}  started={order['started_at']}  "
        f"completed={order['completed_at']}"
    )
    for station in order["stations_detail"]:
        rounds = ", ".join(
            f"#{r['round_no']}:{r['state']}" for r in station["rounds"]
        ) or "no rounds"
        print(
            f"          {station['station_id']:8} returned={str(station['returned']):5} "
            f"reports={station['reports']}  rounds=[{rounds}]"
        )
    print(LINE)


def main() -> None:
    workdir = Path(__file__).resolve().parent
    db_file = workdir / "maintenance_demo.sqlite3"
    for suffix in ("", "-wal", "-shm"):
        Path(str(db_file) + suffix).unlink(missing_ok=True)

    stations = ["NORD-1", "ALP-2", "DUNE-3"]
    with Service(workdir) as service:
        service.set_clock("2026-11-01T05:30:00Z")
        for station in stations:
            service.station(station)
        print("Starting three stations, each with a due self-check at 01:30 local")
        print(LINE)

        # --- a routine lease is already out at NORD-1 --------------------
        leased = service.claim("NORD-1", "routine-nord-1")["claim"]
        assert leased is not None
        print(
            f"\nStep 1  duty-executor already holds routine task {leased['task_id']} "
            f"at NORD-1 (lease until {leased['lease_until']})"
        )

        # --- file the group work order ------------------------------------
        order = service.submit_order("WO-11", stations)
        queued = service.submit_order("WO-12", ["NORD-1"])
        print(
            f"\nStep 2  filed {order['work_order_id']} for {order['stations']} "
            f"({order['status']}) and overlapping {queued['work_order_id']} "
            f"for NORD-1 ({queued['status']})"
        )
        print("        new routine claims now pause at every station in the group")
        for station in stations:
            hold = service.dispatch(station)
            print(
                f"          {station:8} routine dispatch paused="
                f"{hold['routine_dispatch_paused']} ({hold['reason']})"
            )
        replay = service.submit_order("WO-11", list(reversed(stations)))
        print(
            f"        resubmitting the same id and set -> replayed={replay['replayed']} "
            f"(status {replay['status']})"
        )
        blocked = service.claim("NORD-1", "routine-nord-2")
        print(
            f"        a new routine claim at NORD-1 -> claim={blocked['claim']} "
            f"held by {blocked['dispatch_hold']['work_order_id']}"
        )

        # --- the pre-existing lease still reports normally ----------------
        first_start = service.start_order("WO-11")
        print(f"\nStep 3  start request while a routine lease is still valid -> "
              f"started={first_start['started']}")
        for blocker in first_start["blockers"]:
            print(f"        blocked by {blocker}")
        print("        the whole group waits; no station got a partial grant")
        assert all(
            not s["returned"] for s in service.order("WO-11")["stations_detail"]
        )

        reported = service.client.post(
            f"/api/stations/NORD-1/tasks/{leased['task_id']}/reports",
            json={
                "attempt_token": leased["attempt_token"],
                "report_id": "routine-report-1",
                "result": {"temperature_c": -8.5},
            },
        )
        reported.raise_for_status()
        print(
            f"\nStep 4  the lease granted before intake still reports -> "
            f"{reported.json()['status']}"
        )

        started = service.start_order("WO-11")
        assert started["started"] is True
        print(f"        start request again -> started={started['started']} "
              f"(whole group at once)")
        show_order(service.order("WO-11"))

        # --- ALP-2 fails its first trial round ----------------------------
        service.start_round("WO-11", "ALP-2", "alp-round-1")
        failed = service.trial(
            "WO-11", "ALP-2", "alp-round-1", "alp-trial-1", "failed",
            {"error": "hydraulic pressure low"},
        )
        failed.raise_for_status()
        body = failed.json()
        print(
            f"\nStep 5  ALP-2 round 1 reported {body['outcome']} -> "
            f"returned={body['returned']} ({body['station_state']})"
        )
        service.start_round("WO-11", "ALP-2", "alp-round-2")
        stale = service.trial(
            "WO-11", "ALP-2", "alp-round-1", "alp-trial-late", "qualified", {"ok": True}
        )
        print(
            f"        a late round-1 report after round 2 started -> HTTP "
            f"{stale.status_code} {stale.json()['error']['code']}"
        )

        qualified = service.trial(
            "WO-11", "ALP-2", "alp-round-2", "alp-trial-2", "qualified",
            {"pressure_bar": 2.4},
        )
        qualified.raise_for_status()
        print(
            f"        ALP-2 round 2 qualified -> returned={qualified.json()['returned']} "
            f"at {qualified.json()['returned_at']}"
        )

        # --- NORD-1 and DUNE-3 qualify ------------------------------------
        service.start_round("WO-11", "NORD-1", "nord-round-1")
        nord = service.trial(
            "WO-11", "NORD-1", "nord-round-1", "nord-trial-1", "qualified", {"ok": True}
        )
        nord.raise_for_status()
        service.start_round("WO-11", "DUNE-3", "dune-round-1")
        dune = service.trial(
            "WO-11", "DUNE-3", "dune-round-1", "dune-trial-1", "qualified", {"ok": True}
        )
        dune.raise_for_status()
        print(
            f"\nStep 6  NORD-1 and DUNE-3 qualified in round 1 -> "
            f"order status {dune.json()['work_order_status']} at "
            f"{dune.json()['completed_at']}"
        )
        show_order(service.order("WO-11"))

        # Re-sending an accepted trial report verbatim replays it.
        replay = service.trial(
            "WO-11", "NORD-1", "nord-round-1", "nord-trial-1", "qualified", {"ok": True}
        )
        print(
            f"        resending NORD-1's accepted report -> "
            f"replayed={replay.json()['replayed']}"
        )

        # --- routine dispatch resumes -------------------------------------
        # ALP-2 and DUNE-3 are free now.  NORD-1 is handed back too, but the
        # overlapping WO-12 filed at intake still contains it, so NORD-1 stays
        # paused and its pending task cannot be claimed yet.
        for station in stations:
            hold = service.dispatch(station)
            print(
                f"        {station:8} routine dispatch paused="
                f"{hold['routine_dispatch_paused']}"
                + (f" (held by {hold['work_order_id']}, {hold['reason']})" if hold["work_order_id"] else "")
            )
        assert service.dispatch("NORD-1")["work_order_id"] == "WO-12"
        assert service.claim("NORD-1", "routine-nord-after")["claim"] is None

        # --- the queued overlapping order applies to start ----------------
        print("\nStep 7  follow-up WO-12 (submitted while WO-11 held NORD-1)")
        waiting12 = service.start_order("WO-12")
        print(
            f"        WO-11 is {service.order('WO-11')['status']} and no longer "
            f"holds NORD-1, so WO-12 starts -> started={waiting12['started']}"
        )
        show_order(service.order("WO-12"))

        discarded = service.submit_order("WO-13", ["DUNE-3"])
        cancelled13 = service.client.post("/api/work-orders/WO-13/cancel")
        cancelled13.raise_for_status()
        print(
            f"        a waiting order (WO-13) can be withdrawn -> "
            f"status {cancelled13.json()['status']}"
        )
        assert service.claim("DUNE-3", "routine-dune-after")["claim"] is not None
        print("        DUNE-3 (free of any order) can claim a routine task again")

        # --- persistence ---------------------------------------------------
        reopened = Database(str(db_file))
        try:
            with reopened.read() as conn:
                rows = conn.execute(
                    "SELECT work_order_id, status, stations_json FROM work_orders"
                    " ORDER BY order_seq"
                ).fetchall()
            print("\nStep 8  after reopening the database (same file, new handle):")
            for row in rows:
                print(
                    f"        {row['work_order_id']}: {row['status']} "
                    f"{json.loads(row['stations_json'])}"
                )
        finally:
            reopened.close()

        print(
            "\nDone. Routine claims stopped for the whole group at intake, all "
            "three stations\nwere started together only once every lease had "
            "cleared, and each one was brought\nback by a qualified trial "
            "round before routine dispatch resumed."
        )


if __name__ == "__main__":
    main()
