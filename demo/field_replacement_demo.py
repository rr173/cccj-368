#!/usr/bin/env python3
"""Re-runnable field sensor replacement demo (recall -> swap -> trial -> dispatch).

A supplier recall reaches a station whose original installation work order was
closed long ago.  The duty officer finds the affected station through the
recall-impact query, files a new work order, provisions a healthy batch,
swaps the part, proves the station with a trial run and hands it back so
routine self-checks dispatch again.

Everything is driven over real HTTP against an in-process uvicorn server with a
simulated clock.  The demo deletes its own database first, so it can be re-run
at any time and never waits for wall-clock time to pass.

Scenario (all times UTC, station NORD-1 in America/New_York):

  * NORD-1 runs its routine self-checks; the registry holds batch TH-A
    (recalled later) and TH-B (healthy).
  * WO-1 swaps the temperature probe for a TH-A unit and completes.
  * Weeks later the supplier recalls TH-A: stock is quarantined, the impact
    query lists NORD-1's probe even though WO-1 is long completed, and new
    routine claims stop at NORD-1.
  * WO-2 provisions a TH-B probe (atomically), starts, swaps the part (the
    recalled unit goes to quarantine), survives a round invalidation after a
    re-provision + second swap, qualifies a fresh round and hands NORD-1 back.
  * Routine self-checks dispatch again.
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
        self.db_path = workdir / "field_replacement_demo.sqlite3"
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
        self.client.post("/api/clock", json={"now": iso, "freeze": True}).raise_for_status()

    def get(self, path: str) -> dict:
        response = self.client.get(path)
        response.raise_for_status()
        return response.json()

    def post(self, path: str, body: dict | None = None) -> dict:
        response = self.client.post(path, json=body or {})
        response.raise_for_status()
        return response.json()

    def post_raw(self, path: str, body: dict | None = None) -> httpx.Response:
        return self.client.post(path, json=body or {})

    def claim(self, station_id: str, request_id: str) -> dict:
        return self.post(
            f"/api/stations/{station_id}/claims",
            {"request_id": request_id, "executor_id": "duty-executor"},
        )

    def dispatch(self, station_id: str) -> dict:
        return self.get(f"/api/stations/{station_id}/dispatch")

    def provision(self, work_order_id: str, request_id: str, items: list[dict]) -> dict:
        return self.post(
            f"/api/work-orders/{work_order_id}/parts",
            {"request_id": request_id, "items": items},
        )

    def install(
        self, work_order_id: str, request_id: str, station_id: str, position: str, serial: str
    ) -> dict:
        return self.post(
            f"/api/work-orders/{work_order_id}/installations",
            {
                "request_id": request_id,
                "station_id": station_id,
                "position": position,
                "serial": serial,
            },
        )

    def trial(
        self, work_order_id: str, station_id: str, round_id: str, report_id: str, outcome: str
    ) -> httpx.Response:
        return self.post_raw(
            f"/api/work-orders/{work_order_id}/reports",
            {
                "work_order_id": work_order_id,
                "station_id": station_id,
                "round_id": round_id,
                "report_id": report_id,
                "outcome": outcome,
                "result": {"ok": outcome == "qualified"},
            },
        )


def show_dispatch(service: Service, station_id: str) -> None:
    hold = service.dispatch(station_id)
    note = ""
    if hold["recalled_parts"]:
        parts = ", ".join(
            f"{p['position']}={p['serial']}({p['batch_id']})" for p in hold["recalled_parts"]
        )
        note = f", recalled in place: {parts}"
    print(
        f"        {station_id}: routine dispatch paused="
        f"{hold['routine_dispatch_paused']} (reason={hold['reason']}{note})"
    )


def main() -> None:
    workdir = Path(__file__).resolve().parent
    db_file = workdir / "field_replacement_demo.sqlite3"
    for suffix in ("", "-wal", "-shm"):
        Path(str(db_file) + suffix).unlink(missing_ok=True)

    with Service(workdir) as service:
        service.set_clock("2026-11-01T05:35:00Z")
        service.post(
            "/api/stations",
            {"station_id": "NORD-1", "name": "Nordic 1", "timezone": "America/New_York"},
        )
        service.post(
            "/api/stations/NORD-1/checks",
            {"check_id": "TEMP", "name": "Thermometer self-check"},
        )
        service.post(
            "/api/stations/NORD-1/checks/TEMP/rules",
            {
                "weekdays": [1, 2, 3, 4, 5, 6, 7],
                "local_hour": 1,
                "local_minute": 30,
                "duration_minutes": 600,
                "effective_local_date": "2026-11-01",
            },
        )
        print("NORD-1 registered with a daily 01:30 local self-check")
        print(LINE)

        # --- normal operation: a routine self-check goes out -------------
        lease = service.claim("NORD-1", "routine-1")["claim"]
        service.post(
            f"/api/stations/NORD-1/tasks/{lease['task_id']}/reports",
            {
                "attempt_token": lease["attempt_token"],
                "report_id": "routine-report-1",
                "result": {"temperature_c": -8.5},
            },
        )
        print(f"\nStep 1  routine self-check {lease['task_id']} claimed and reported")

        # --- stock the shelf ---------------------------------------------
        for serial, batch in (("SN-A1", "TH-A"), ("SN-A2", "TH-A"),
                              ("SN-B1", "TH-B"), ("SN-B2", "TH-B")):
            service.post("/api/sensors", {"serial": serial, "batch_id": batch})
        print("\nStep 2  sensors registered: SN-A1/SN-A2 (batch TH-A), "
              "SN-B1/SN-B2 (batch TH-B)")

        # --- WO-1 installs a TH-A probe and completes ---------------------
        service.post("/api/work-orders", {"work_order_id": "WO-1", "stations": ["NORD-1"]})
        service.provision(
            "WO-1", "prov-1",
            [{"station_id": "NORD-1", "position": "temp-probe", "batch_id": "TH-A"}],
        )
        service.post("/api/work-orders/WO-1/start")
        service.install("WO-1", "inst-1", "NORD-1", "temp-probe", "SN-A1")
        service.post("/api/work-orders/WO-1/stations/NORD-1/rounds", {"round_id": "wo1-r1"})
        service.trial("WO-1", "NORD-1", "wo1-r1", "wo1-trial-1", "qualified").raise_for_status()
        order = service.get("/api/work-orders/WO-1")
        print(
            f"\nStep 3  WO-1 installed SN-A1 (batch TH-A) at temp-probe, trialled"
            f" qualified -> order {order['status']}"
        )

        # --- weeks later: the supplier recalls TH-A -----------------------
        # (01:30 local = 06:30 UTC after the Nov 1 fall-back to EST; the
        #  daily task for 2026-11-20 is due and inside its 600-minute window)
        service.set_clock("2026-11-20T06:35:00Z")
        recall = service.post(
            "/api/recalls", {"batch_id": "TH-A", "reason": "supplier bulletin SB-2026-118"}
        )
        print(
            f"\nStep 4  2026-11-20: TH-A recalled -> {recall['quarantined_sensors']} "
            f"in-stock unit(s) quarantined, {recall['lapsed_reservations']} "
            f"reservation(s) lapsed; installed units stay in place"
        )

        # The demo's starting point: which stations still carry TH-A, even
        # though the installing work order closed long ago?
        impact = service.get("/api/recalls/TH-A/impact")
        for entry in impact["in_place"]:
            print(
                f"        recall impact: {entry['station_id']} {entry['position']} "
                f"holds {entry['serial']} (installed by {entry['work_order_id']}, "
                f"now {entry['work_order_status']})"
            )
        late = service.post("/api/sensors", {"serial": "SN-A3", "batch_id": "TH-A"})
        print(f"        a late TH-A arrival (SN-A3) registers as {late['status']}")

        # --- the recall pauses new routine claims -------------------------
        show_dispatch(service, "NORD-1")
        blocked = service.claim("NORD-1", "routine-blocked")
        print(
            f"        new routine claim -> claim={blocked['claim']} "
            f"({blocked['dispatch_hold']['reason']})"
        )

        # --- WO-2: provision a healthy batch ------------------------------
        service.post("/api/work-orders", {"work_order_id": "WO-2", "stations": ["NORD-1"]})
        greedy = service.post_raw(
            "/api/work-orders/WO-2/parts",
            {
                "request_id": "prov-2-greedy",
                "items": [
                    {"station_id": "NORD-1", "position": "temp-probe", "batch_id": "TH-B"},
                    {"station_id": "NORD-1", "position": "humidity-probe", "batch_id": "TH-B"},
                    {"station_id": "NORD-1", "position": "pressure-probe", "batch_id": "TH-B"},
                ],
            },
        )
        print(
            f"\nStep 5  WO-2 filed; a 3-position application against 2 in-stock "
            f"TH-B units -> HTTP {greedy.status_code} "
            f"{greedy.json()['error']['code']}"
            f" {greedy.json()['error']['details']['shortages']}"
        )
        print(f"        plan untouched: {service.get('/api/work-orders/WO-2/parts')['parts']}")
        applied = service.provision(
            "WO-2", "prov-2",
            [{"station_id": "NORD-1", "position": "temp-probe", "batch_id": "TH-B"}],
        )
        print(
            f"        temp-probe -> TH-B provisioned "
            f"(reservation {applied['applied'][0]['reservation_id']}, one quota held)"
        )

        # --- start and swap ------------------------------------------------
        started = service.post("/api/work-orders/WO-2/start")
        print(f"\nStep 6  WO-2 start -> started={started['started']} "
              f"(plan fully provisioned)")
        early = service.post_raw("/api/work-orders/WO-2/stations/NORD-1/rounds",
                                 {"round_id": "too-early"})
        print(
            f"        trial round before the swap -> HTTP {early.status_code} "
            f"{early.json()['error']['code']}"
        )
        swap = service.install("WO-2", "inst-2", "NORD-1", "temp-probe", "SN-B1")
        print(
            f"        installed SN-B1: reservation consumed, old {swap['old_serial']} "
            f"-> {swap['old_serial_disposition']} (recalled batch)"
        )
        replay = service.install("WO-2", "inst-2", "NORD-1", "temp-probe", "SN-B1")
        conflict = service.post_raw(
            "/api/work-orders/WO-2/installations",
            {
                "request_id": "inst-2",
                "station_id": "NORD-1",
                "position": "temp-probe",
                "serial": "SN-B2",
            },
        )
        print(
            f"        same install request replays (replayed={replay['replayed']}); "
            f"same id with another serial -> HTTP {conflict.status_code} "
            f"{conflict.json()['error']['code']}"
        )
        impact = service.get("/api/recalls/TH-A/impact")
        print(f"        TH-A recall impact now: {impact['in_place']}")
        show_dispatch(service, "NORD-1")
        print("        (the recalled unit is gone, but WO-2's own hold continues)")

        # --- a plan change invalidates the round ---------------------------
        service.post("/api/work-orders/WO-2/stations/NORD-1/rounds", {"round_id": "wo2-r1"})
        service.provision(
            "WO-2", "prov-3",
            [{"station_id": "NORD-1", "position": "temp-probe", "batch_id": "TH-B"}],
        )
        service.install("WO-2", "inst-3", "NORD-1", "temp-probe", "SN-B2")
        stale = service.trial("WO-2", "NORD-1", "wo2-r1", "wo2-trial-late", "qualified")
        print(
            f"\nStep 7  re-provision + second swap (SN-B2 in, SN-B1 back to stock)"
            f" invalidated round wo2-r1; its late report -> HTTP {stale.status_code} "
            f"{stale.json()['error']['code']}"
        )

        # --- a valid trial round hands the station back --------------------
        service.post("/api/work-orders/WO-2/stations/NORD-1/rounds", {"round_id": "wo2-r2"})
        qualified = service.trial("WO-2", "NORD-1", "wo2-r2", "wo2-trial-2", "qualified")
        qualified.raise_for_status()
        body = qualified.json()
        print(
            f"\nStep 8  fresh round wo2-r2 qualified -> returned={body['returned']}, "
            f"order {body['work_order_status']}"
        )
        history = service.get("/api/stations/NORD-1/assembly/history")
        for swap_row in history["installations"]:
            print(
                f"        swap #{swap_row['install_seq']}: {swap_row['work_order_id']} "
                f"{swap_row['position']} {swap_row['old_serial']} -> "
                f"{swap_row['new_serial']}"
            )
        assembly = service.get("/api/stations/NORD-1/assembly")
        current = assembly["assembly"][0]
        print(
            f"        current assembly: {current['position']} = {current['serial']} "
            f"(batch {current['batch_id']}, recalled={current['batch_recalled']})"
        )

        # --- routine dispatch resumes ---------------------------------------
        show_dispatch(service, "NORD-1")
        resumed = service.claim("NORD-1", "routine-resumed")["claim"]
        service.post(
            f"/api/stations/NORD-1/tasks/{resumed['task_id']}/reports",
            {
                "attempt_token": resumed["attempt_token"],
                "report_id": "routine-report-2",
                "result": {"temperature_c": -9.1},
            },
        )
        print(
            f"        routine self-check {resumed['task_id']} claimed and reported "
            f"again after the valid trial"
        )

        # --- persistence -----------------------------------------------------
        reopened = Database(str(db_file))
        try:
            with reopened.read() as conn:
                sensors = conn.execute(
                    "SELECT serial, batch_id, status FROM sensors ORDER BY serial"
                ).fetchall()
                reservations = conn.execute(
                    "SELECT work_order_id, batch_id, state FROM part_reservations"
                    " ORDER BY reservation_id"
                ).fetchall()
                recalled = conn.execute(
                    "SELECT batch_id FROM batches WHERE recalled_us IS NOT NULL"
                ).fetchall()
            print("\nStep 9  after reopening the database (same file, new handle):")
            for row in sensors:
                print(f"        {row['serial']:6} {row['batch_id']}  {row['status']}")
            for row in reservations:
                print(
                    f"        reservation {row['work_order_id']} {row['batch_id']}"
                    f"  {row['state']}"
                )
            print(f"        recalled batches: {[r['batch_id'] for r in recalled]}")
        finally:
            reopened.close()

        print(
            "\nDone. The recall impact query found NORD-1 still carrying TH-A long\n"
            "after WO-1 closed, the recall paused new self-check claims, WO-2 swapped\n"
            "the part under an atomic provisioning plan, and a valid trial round\n"
            "handed the station back so routine dispatch resumed."
        )


if __name__ == "__main__":
    main()
