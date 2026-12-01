"""A simulated station duty desk (the HTTP receiver of report notifications).

Run standalone::

    PYTHONPATH=$PWD/_vendor_libs:$PWD python -m scheduler.desk --port 9100

or embed one in a process (the demos do that).  A desk de-duplicates by
``notification_id``: a re-delivery of a notification it already accepted is
answered with the same acknowledgement and does not create a second entry.  It
is a plain local HTTP server, so the scheduler's outbox talks to it over real
HTTP.

For deterministic demos the behaviour can be switched at runtime:

* ``ack``        – 200 with ``{"ack": <notification_id>}`` (a signature)
* ``no_ack``     – 200 without the id (not a signature)
* ``wrong_ack``  – 200 with a different id (not a signature)
* ``error``      – HTTP 500 (not a signature)
* ``slow:<secs>``– delay longer than the client timeout, then answer
* ``hold``       – keep the request open until :meth:`release_held`; the
                   released request carries its pre-handover snapshot
* ``down``       – the port is closed (connection refused)

Every request is recorded together with the outcome, so a demo can print what
the desk saw and what it accepted.
"""

from __future__ import annotations

import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Optional


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class DutyDesk:
    def __init__(self, desk_id: str, port: Optional[int] = None, *, host: str = "127.0.0.1"):
        self.desk_id = desk_id
        self.host = host
        self.port = port or free_port()
        self.base_url = f"http://{host}:{self.port}"
        self.mode = "ack"
        self.mode_detail: dict[str, Any] = {}
        self.received: list[dict[str, Any]] = []
        self.signed: dict[str, dict[str, Any]] = {}
        self._lock = threading.Lock()
        self._server: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None
        self._held: list[threading.Event] = []

    # -- lifecycle -------------------------------------------------------
    def start(self) -> "DutyDesk":
        if self._server is not None:
            return self
        desk = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):  # noqa: N802 - http.server API
                length = int(self.headers.get("content-length") or 0)
                raw = self.rfile.read(length) if length else b"{}"
                try:
                    envelope = json.loads(raw)
                except ValueError:
                    envelope = {"raw": raw.decode("utf-8", "replace")}
                status, body = desk._answer(envelope)
                encoded = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(encoded)))
                self.end_headers()
                try:
                    self.wfile.write(encoded)
                except (BrokenPipeError, ConnectionResetError):
                    # The client gave up before the reply arrived; that is
                    # indistinguishable from a lost reply.
                    pass

            def do_GET(self):  # noqa: N802 - http.server API
                if self.path == "/state":
                    status, body = 200, desk.snapshot()
                else:
                    status, body = 404, {"error": "not found"}
                encoded = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, *args):  # silence
                return

        self._server = ThreadingHTTPServer((self.host, self.port), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(
            target=self._server.serve_forever, name=f"desk-{self.desk_id}", daemon=True
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        self.release_held()
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def __enter__(self) -> "DutyDesk":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()

    # -- behaviour -------------------------------------------------------
    def set_mode(self, mode: str, **detail: Any) -> None:
        with self._lock:
            self.mode = mode
            self.mode_detail = detail

    def release_held(self) -> None:
        with self._lock:
            held = list(self._held)
            self._held.clear()
        for event in held:
            event.set()

    def _answer(self, envelope: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        notification_id = envelope.get("notification_id")
        with self._lock:
            mode, detail = self.mode, dict(self.mode_detail)
        hold_event = None
        if mode == "hold":
            hold_event = threading.Event()
            with self._lock:
                self._held.append(hold_event)
            # Wait for the demo to hand the station over before answering.
            hold_event.wait(timeout=detail.get("timeout", 30))
            with self._lock:
                if hold_event in self._held:
                    self._held.remove(hold_event)
            mode = detail.get("then", "ack")
        if mode.startswith("slow:"):
            time.sleep(float(mode.split(":", 1)[1]))
            mode = "ack"

        entry = {
            "desk_id": self.desk_id,
            "notification_id": notification_id,
            "category": envelope.get("category"),
            "station_id": envelope.get("station_id"),
            "report_id": envelope.get("report_id"),
            "at_wall": time.time(),
        }
        with self._lock:
            status, body = 200, {"ack": notification_id}
            already = str(notification_id) in self.signed
            if mode == "ack":
                if not already:
                    self.signed[str(notification_id)] = dict(entry)
                entry["outcome"] = "signed"
            elif mode == "no_ack":
                status, body = 200, {"ok": True}
                entry["outcome"] = "no_ack"
            elif mode == "wrong_ack":
                status, body = 200, {"ack": "some-other-notification"}
                entry["outcome"] = "wrong_ack"
            elif mode == "error":
                status, body = 500, {"error": "desk failure"}
                entry["outcome"] = "error"
            elif mode == "down":
                status, body = 503, {"error": "desk down"}
                entry["outcome"] = "down"
            else:
                if not already:
                    self.signed[str(notification_id)] = dict(entry)
                entry["outcome"] = "signed"
            # De-duplication: a notification id already accepted is answered
            # the same way and only marked as a duplicate, never re-created.
            entry["deduplicated"] = already and entry["outcome"] == "signed"
            self.received.append(entry)
        return status, body

    # -- inspection ------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "desk_id": self.desk_id,
                "mode": self.mode,
                "received": list(self.received),
                "signed": list(self.signed),
            }

    def received_count(self, category: Optional[str] = None, station_id: Optional[str] = None) -> int:
        with self._lock:
            return sum(
                1
                for r in self.received
                if (category is None or r["category"] == category)
                and (station_id is None or r["station_id"] == station_id)
            )

    def signed_ids(self, category: Optional[str] = None, station_id: Optional[str] = None) -> list[str]:
        with self._lock:
            return [
                notification_id
                for notification_id, entry in self.signed.items()
                if (category is None or entry["category"] == category)
                and (station_id is None or entry["station_id"] == station_id)
            ]

    def wait_for(self, predicate, timeout: float = 5.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._lock:
                if predicate(self):
                    return True
            time.sleep(0.005)
        return False


if __name__ == "__main__":  # pragma: no cover - manual use
    import argparse

    parser = argparse.ArgumentParser(description="Run a simulated duty desk")
    parser.add_argument("--port", type=int, default=9100)
    parser.add_argument("--desk-id", default="DESK-LOCAL")
    args = parser.parse_args()
    desk = DutyDesk(args.desk_id, args.port).start()
    print(f"duty desk {args.desk_id} listening on {desk.base_url}")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        desk.stop()
