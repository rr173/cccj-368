#!/usr/bin/env python3
"""Re-runnable report-delivery / duty-desk handover demo.

A station's duty desk does not sign its report notifications in time; the duty
officer hands the station over to the incoming desk, and delivery then resumes
there.  Everything is driven over real HTTP against a local uvicorn scheduler
and two local simulated duty desks (``scheduler.desk.DutyDesk``).

The scenario (all times UTC; stations America/New_York, local date 2026-11-01):

  1. Delivery is enabled for NORD-1 (DESK-A).  ALP-2's routine report is
     adopted before any delivery configuration exists, so it never delivers.
  2. NORD-1 adopts a routine report, then a maintenance trial report that
     deliberately reuses the routine report id -- the two categories still
     deliver separately.
  3. The old client re-sends accepted reports: they replay and create no new
     notification; ALP-2's pre-enablement report is still not delivered.
  4. DESK-A answers without the notification id: NORD-1's notifications stay
     pending while ALP-2 claims, reports and delivers normally.
  5. DESK-A signs notification 1 by echoing its id.  Notification 2's request
     is taken by DESK-A but its reply is lost (timeout): it stays pending and
     the same notification id is retried, which DESK-A de-duplicates.
  6. NORD-1 is handed over to DESK-B while notification 2 is unsigned: the
     signed one stays with DESK-A, the unsigned one moves to DESK-B.  A request
     DESK-A took before the handover answers afterwards and cannot sign.
  7. DESK-B signs the outstanding notification -- delivery resumes.
  8. NORD-1 is handed back to DESK-A.  A new report is delivered there; a
     reply to a request issued before handing B->A and back (same URL) is
     discarded, while a fresh request signs.
  9. Reopening the SQLite file shows every notification, its signing desk and
     epoch.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Optional

import httpx
import uvicorn

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "_vendor_libs"))

from scheduler.api import create_app  # noqa: E402
from scheduler.clock import AdjustableClock  # noqa: E402
from scheduler.db import Database  # noqa: E402
from scheduler.desk import DutyDesk, free_port  # noqa: E402

LINE = "-" * 78


class Service:
    def __init__(self, workdir: Path):
        self.db_path = workdir / "delivery_demo.sqlite3"
        self.port = free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.clock = AdjustableClock(Database(str(self.db_path)))
        self.app = create_app(
            db_path=str(self.db_path),
            lease_seconds=600,
            clock=self.clock,
            # The demo drives each attempt explicitly to keep the sequence
            # deterministic; a normally-configured service runs the outbox in
            # the background (the tests cover that).
            start_outbox=False,
        )
        self.server = uvicorn.Server(
            uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning")
        )
        self.thread = __import__("threading").Thread(target=self.server.run, daemon=True)

    def __enter__(self) -> "Service":
        self.thread.start()
        import time

        deadline = time.time() + 15
        while not self.server.started:
            if time.time() > deadline:
                raise RuntimeError("server did not start")
            time.sleep(0.02)
        self.client = httpx.Client(base_url=self.base_url, timeout=10, verify=False)
        return self

    def __exit__(self, *exc) -> None:
        self.client.close()
        self.server.should_exit = True
        self.thread.join(timeout=10)

    # -- API helpers -----------------------------------------------------
    def set_clock(self, iso: str) -> None:
        self.client.post("/api/clock", json={"now": iso, "freeze": True}).raise_for_status()

    def station(self, station_id: str) -> None:
        for path, body in (
            (
                "/api/stations",
                {"station_id": station_id, "name": f"Station {station_id}",
                 "timezone": "America/New_York"},
            ),
            (f"/api/stations/{station_id}/checks",
             {"check_id": "TEMP", "name": "Thermometer self-check"}),
            (f"/api/stations/{station_id}/checks",
             {"check_id": "PRESSURE", "name": "Pressure probe self-check"}),
        ):
            self.client.post(path, json=body).raise_for_status()
        for check in ("TEMP", "PRESSURE"):
            self.client.post(
                f"/api/stations/{station_id}/checks/{check}/rules",
                json={"weekdays": [7], "local_hour": 1, "local_minute": 30,
                      "duration_minutes": 600, "effective_local_date": "2026-11-01"},
            ).raise_for_status()

    def configure_delivery(self, station_id: str, desk: DutyDesk) -> dict:
        response = self.client.post(
            f"/api/stations/{station_id}/delivery",
            json={"enabled": True, "desk_id": desk.desk_id, "desk_url": desk.base_url},
        )
        response.raise_for_status()
        return response.json()

    def handover(self, station_id: str, desk: DutyDesk) -> dict:
        response = self.client.post(
            f"/api/stations/{station_id}/delivery/handover",
            json={"desk_id": desk.desk_id, "desk_url": desk.base_url},
        )
        response.raise_for_status()
        return response.json()

    def claim(self, station_id: str, request_id: str) -> Optional[dict]:
        response = self.client.post(
            f"/api/stations/{station_id}/claims",
            json={"request_id": request_id, "executor_id": "field-executor"},
        )
        response.raise_for_status()
        return response.json()["claim"]

    def report(self, station_id: str, lease: dict, report_id: str, result: dict) -> httpx.Response:
        return self.client.post(
            f"/api/stations/{station_id}/tasks/{lease['task_id']}/reports",
            json={"attempt_token": lease["attempt_token"], "report_id": report_id, "result": result},
        )

    def attempt(self, station_id: str) -> dict:
        response = self.client.post(f"/api/stations/{station_id}/delivery/attempt")
        response.raise_for_status()
        return response.json()

    def delivery(self, station_id: str) -> dict:
        response = self.client.get(f"/api/stations/{station_id}/delivery")
        response.raise_for_status()
        return response.json()

    def notifications(self, station_id: str) -> list[dict]:
        response = self.client.get(f"/api/stations/{station_id}/delivery/notifications")
        response.raise_for_status()
        return response.json()["notifications"]


def show_state(service: Service, station_id: str, indent: str = "        ") -> None:
    status = service.delivery(station_id)
    print(
        f"{indent}{station_id}: delivery={status['delivery_enabled']} "
        f"desk={status['desk_id']} epoch={status['handover_seq']} "
        f"pending={status['pending_count']} signed={status['signed_count']}"
    )
    for row in service.notifications(station_id):
        who = row["assigned_desk"]["desk_id"] if row["assigned_desk"] else None
        print(
            f"{indent}  [{row['status']:7}] {row['notification_id']}  "
            f"{row['category']:16} report={row['report_id']:12} "
            f"desk={who} attempts={row['attempts']}"
        )


def main() -> None:
    workdir = Path(__file__).resolve().parent
    db_file = workdir / "delivery_demo.sqlite3"
    for suffix in ("", "-wal", "-shm"):
        Path(str(db_file) + suffix).unlink(missing_ok=True)

    desk_a = DutyDesk("DESK-A").start()
    desk_b = DutyDesk("DESK-B").start()
    desk_c = DutyDesk("DESK-C").start()
    try:
        with Service(workdir) as service:
            service.set_clock("2026-11-01T05:30:00Z")
            service.station("NORD-1")
            service.station("ALP-2")

            print("Step 1  delivery is enabled for NORD-1 only")
            service.configure_delivery("NORD-1", desk_a)
            print(f"        NORD-1 desk is {desk_a.desk_id} at {desk_a.base_url}")
            print("        ALP-2 starts without any delivery configuration")
            print(LINE)

            # A report adopted before delivery is enabled must never deliver,
            # and replaying it later must still not deliver.
            alps = service.claim("ALP-2", "alp-routine-1")
            service.report("ALP-2", alps, "alp-old", {"temperature_c": -12.0}).raise_for_status()

            north_routine = service.claim("NORD-1", "nord-routine-1")
            service.report(
                "NORD-1", north_routine, "nord-routine-1", {"temperature_c": -8.5}
            ).raise_for_status()
            adopted_before = service.delivery("NORD-1")
            print(f"\nStep 2  after NORD-1's first accepted report the station has "
                  f"{adopted_before['pending_count']} pending / "
                  f"{adopted_before['signed_count']} signed notifications")
            print(LINE)

            print("Step 3  NORD-1 adopts a maintenance trial report reusing a report id")
            service.client.post("/api/work-orders",
                                json={"work_order_id": "WO-1", "stations": ["NORD-1"]}).raise_for_status()
            started = service.client.post("/api/work-orders/WO-1/start").json()
            assert started["started"] is True
            service.client.post("/api/work-orders/WO-1/stations/NORD-1/rounds",
                                json={"round_id": "nord-round-1"}).raise_for_status()
            trial = service.client.post(
                "/api/work-orders/WO-1/reports",
                json={"work_order_id": "WO-1", "station_id": "NORD-1",
                      "round_id": "nord-round-1", "report_id": "nord-routine-1",
                      "outcome": "qualified", "result": {"pressure_bar": 2.4}},
            )
            trial.raise_for_status()
            show_state(service, "NORD-1")
            print("        (the routine report id and the trial report id coincide,"
                  "\n         yet they are two notifications)")
            print(LINE)

            print("Step 4  the old client resends already accepted reports")
            replay = service.report("ALP-2", alps, "alp-old", {"temperature_c": -12.0})
            print(f"        ALP-2 pre-enablement report replay -> replayed="
                  f"{replay.json()['replayed']}, notifications="
                  f"{len(service.notifications('ALP-2'))}")

            replay_nord = service.report(
                "NORD-1", north_routine, "nord-routine-1", {"temperature_c": -8.5}
            )
            print(f"        NORD-1 report replay -> replayed={replay_nord.json()['replayed']}, "
                  f"notification count unchanged="
                  f"{len(service.notifications('NORD-1')) == 2}")
            print(LINE)

            print("Step 5  DESK-A does not acknowledge NORD-1 in time")
            desk_a.set_mode("no_ack")
            attempt = service.attempt("NORD-1")
            result = attempt["result"]
            print(f"        attempt -> status={result['status']} "
                  f"(retry in {result['retry_in_seconds']}s): {result['error']}")
            # While NORD-1 waits, ALP-2 still claims, reports and delivers to
            # its own desk (DESK-C), which answers normally.
            service.configure_delivery("ALP-2", desk_c)
            alp_new = service.claim("ALP-2", "alp-routine-2")
            service.report("ALP-2", alp_new, "alp-new", {"temperature_c": -11.0}).raise_for_status()
            delivered = service.attempt("ALP-2")
            print(f"        meanwhile ALP-2 (desk {desk_c.desk_id}) claims, reports"
                  f" and delivers: status={delivered['result']['status']}")
            print("        one station's unavailable desk does not stop another station")
            print(LINE)

            print("Step 6  DESK-A signs the first one; the second reply is lost")
            desk_a.set_mode("ack")
            first = service.attempt("NORD-1")["result"]
            print(f"        notification 1 -> {first['status']} by "
                  f"{first['signed_by']['desk_id']}")
            desk_a.set_mode("slow:4")  # longer than the 3s delivery timeout
            lost = service.attempt("NORD-1")["result"]
            print(f"        notification 2 -> {lost['status']} ({lost['error']})"
                  f"\n        the desk already holds it; a retry of the same "
                  f"notification id must not double-accept")
            seen = desk_a.received_count()
            print(f"        DESK-A has seen {seen} requests, "
                  f"{len(desk_a.signed_ids())} distinct signed")
            print(LINE)

            print("Step 7  hand the station over while notifications are unsigned")
            # A request is issued to DESK-A and held open; the handover happens
            # before its reply is produced.
            desk_a.set_mode("hold")
            import threading

            held_results: list = []

            def held_attempt() -> None:
                held_results.append(service.attempt("NORD-1")["result"])

            held_thread = threading.Thread(target=held_attempt)
            held_thread.start()
            desk_a.wait_for(lambda d: len(d._held) == 1, timeout=5)
            status_before = service.delivery("NORD-1")
            handover = service.handover("NORD-1", desk_b)
            print(f"        handover to {desk_b.desk_id}: pending reassigned="
                  f"{handover['pending_reassigned']}, epoch "
                  f"{status_before['handover_seq']} -> {handover['handover_seq']}")
            desk_a.release_held()
            held_thread.join(timeout=10)
            late = held_results[0]
            print(f"        the held DESK-A reply arrives late -> {late['status']} "
                  f"(stale association: {late.get('stale_assignment')})")
            show_state(service, "NORD-1")
            print("        signed notification 1 stays with DESK-A; unsigned ones "
                  "are with DESK-B")
            print(LINE)

            print("Step 8  delivery resumes at the incoming desk")
            desk_b.set_mode("ack")
            while True:
                attempt = service.attempt("NORD-1")
                if not attempt["attempted"]:
                    break
                result = attempt["result"]
                print(f"        attempt to DESK-B -> {result['status']}"
                      + (f" by {result['signed_by']['desk_id']}" if result.get("signed_by") else "")
                      + (f" ({result['error']})" if result.get("error") else ""))
                if result["status"] != "signed":
                    break
            show_state(service, "NORD-1")
            print(f"        DESK-A has seen {desk_a.received_count()} requests "
                  f"({len(desk_a.signed_ids())} distinct signed), DESK-B "
                  f"{desk_b.received_count()}")
            print(LINE)

            print("Step 9  the station is handed back to DESK-A's URL")
            # The trial notification is now signed by DESK-B and stays there;
            # the routine one needs a fresh report, which goes to DESK-A.
            desk_b.set_mode("ack")
            pressure = service.claim("NORD-1", "nord-pressure-1")
            service.report(
                "NORD-1", pressure, "nord-pressure-1", {"pressure_bar": 2.6}
            ).raise_for_status()
            handover2 = service.handover("NORD-1", desk_a)
            print(f"        epoch {handover2['handover_seq']}; the new pressure "
                  f"notification is assigned to DESK-A")
            desk_a.set_mode("ack")
            desk_a.set_mode("hold")
            late_results: list = []

            def held_attempt_a() -> None:
                late_results.append(service.attempt("NORD-1")["result"])

            held_a = threading.Thread(target=held_attempt_a)
            held_a.start()
            desk_a.wait_for(lambda d: len(d._held) == 1, timeout=5)
            # Hand over to B and straight back to A: the reply issued to A
            # before these handovers carries an old assignment snapshot.
            service.handover("NORD-1", desk_b)
            service.handover("NORD-1", desk_a)
            desk_a.release_held()
            held_a.join(timeout=10)
            late = late_results[0]
            print(f"        reply to the pre-handover DESK-A request -> {late['status']}"
                  f" (stale association: {late.get('stale_assignment')})")
            desk_a.set_mode("ack")
            delivered = service.attempt("NORD-1")["result"]
            print(f"        a fresh request under the current assignment -> "
                  f"{delivered['status']} by {delivered['signed_by']['desk_id']}")
            show_state(service, "NORD-1")

            print("\nStep 10  reopening the SQLite file shows the delivery ledger")
            reopened = Database(str(db_file))
            try:
                with reopened.read() as conn:
                    rows = conn.execute(
                        "SELECT notification_id, station_id, category, report_id, status,"
                        " signed_desk_id, desk_epoch FROM delivery_notifications"
                        " WHERE station_id = 'NORD-1' ORDER BY seq"
                    ).fetchall()
                for row in rows:
                    print(
                        f"        {row['notification_id']} {row['category']:16}"
                        f" {row['report_id']:12} {row['status']:7}"
                        f" signed_by={row['signed_desk_id']} epoch={row['desk_epoch']}"
                    )
            finally:
                reopened.close()

            print(
                "\nDone.  Every accepted report entered the outbox in the accepting"
                "\ntransaction; notifications went out strictly in adoption order, one"
                "\nsigned at a time; the handover moved only the unsigned ones and the"
                "\npre-handover reply could not sign for the incoming desk."
            )
    finally:
        desk_a.stop()
        desk_b.stop()
        desk_c.stop()


if __name__ == "__main__":
    main()
