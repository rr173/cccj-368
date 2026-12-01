"""HTTP delivery of adopted reports to station duty desks.

The ledger and the delivery outbox live in the same SQLite database.  Acceptance
of a report writes its notification in the accepting transaction, so a report
that is in the ledger is never lost for delivery, even across an immediate
process exit.  This module only moves notifications from the outbox over
HTTP; all state transitions re-enter :class:`~scheduler.service.Scheduler` under
its ``BEGIN IMMEDIATE`` write transactions.

Delivery rules implemented here:

* strictly one in-flight notification per station, oldest unsigned first;
* the reply must be a 2xx HTTP response that echoes the *same* notification
  id; timeouts, other statuses, wrong/missing ids and replies to a request
  issued under an older assignment all count as "not signed" and are retried
  later with the same notification id (so the receiver can de-duplicate);
* one station's desk being slow or down never blocks another station's
  deliveries (each station is delivered on its own worker task), and never
  blocks the scheduling API (HTTP runs outside the database transaction).
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import httpx

from .service import DELIVERY_SIGNED, Scheduler

UTC = timezone.utc

# (desk_url, envelope) -> partial outcome dict.  A transport reports the
# envelope fields (desk_epoch / assignment_seq / desk_id / desk_url) itself is
# not responsible for; the outbox adds those from the fetched assignment.
Transport = Callable[[str, dict[str, Any]], dict[str, Any]]


def wall_us() -> int:
    return int(datetime.now(UTC).timestamp() * 1_000_000)


def http_transport(
    desk_url: str, envelope: dict[str, Any], *, timeout: float = 3.0
) -> dict[str, Any]:
    """POST one notification envelope and classify the reply.

    The desk's reply body must be JSON containing ``{"ack": "<notification_id>"}``
    (``{"notification_id": ...}`` is also accepted).  Anything less is a
    non-acknowledgement and leaves the notification pending.
    """

    try:
        # A plain-http desk does not use TLS at all; not verifying keeps httpx
        # from loading a CA bundle that minimal containers may not have (the
        # same issue the README notes for demos).  https desks are verified.
        if desk_url.startswith("http://"):
            client = httpx.Client(timeout=timeout, verify=False)
        else:
            client = httpx.Client(timeout=timeout)
        with client as client:
            response = client.post(desk_url, json=envelope)
    except httpx.TimeoutException as exc:
        return {"ok": False, "error": f"timeout: {exc}"}
    except httpx.RequestError as exc:
        return {"ok": False, "error": f"request failed: {exc}"}
    if response.status_code // 100 != 2:
        return {
            "ok": False,
            "error": f"desk answered HTTP {response.status_code}",
            "http_status": response.status_code,
        }
    try:
        body = response.json()
    except ValueError:
        return {"ok": False, "error": "desk reply is not JSON"}
    if not isinstance(body, dict):
        return {"ok": False, "error": "desk reply is not a JSON object"}
    echoed = body.get("ack", body.get("notification_id"))
    ok = echoed == envelope["notification_id"]
    return {
        "ok": ok,
        "echoed_id": echoed,
        "http_status": response.status_code,
        "received_wall_us": wall_us(),
        "error": None if ok else "desk echoed a wrong or missing notification id",
    }


def notification_envelope(assignment: dict[str, Any]) -> dict[str, Any]:
    payload = assignment["payload"]
    return {
        "notification_id": assignment["notification_id"],
        "category": payload["category"],
        "station_id": payload["station_id"],
        "report_id": payload["report_id"],
        "adopted_at": payload.get("accepted_at"),
        "report": payload,
    }


class DeliveryOutbox:
    """Background outbox: one short HTTP exchange per station at a time."""

    def __init__(
        self,
        scheduler: Scheduler,
        *,
        transport: Optional[Transport] = None,
        interval: float = 0.5,
        max_workers: int = 8,
        timeout: float = 3.0,
    ):
        self.scheduler = scheduler
        self.transport: Transport = transport or (
            lambda url, envelope: http_transport(url, envelope, timeout=timeout)
        )
        self.interval = interval
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="delivery"
        )
        self._lock = threading.Lock()
        self._inflight: set[str] = set()
        self._station_locks: dict[str, threading.Lock] = {}

    # -- lifecycle -------------------------------------------------------
    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="delivery-outbox", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=10)
        self._executor.shutdown(wait=False, cancel_futures=True)

    def wake(self) -> None:
        """Ask the poller to look for work now (e.g. after acceptance)."""

        self._wake.set()

    # -- polling ---------------------------------------------------------
    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                assignments = self.scheduler.delivery_assignments()
            except Exception:  # noqa: BLE001 - a poll must never kill the worker
                assignments = []
            for assignment in assignments:
                self._schedule(assignment["station_id"])
            self._wake.wait(self.interval)
            self._wake.clear()

    def _schedule(self, station_id: str) -> None:
        with self._lock:
            if station_id in self._inflight:
                return
            self._inflight.add(station_id)
        try:
            self._executor.submit(self._drain_station, station_id)
        except RuntimeError:  # executor already shut down
            with self._lock:
                self._inflight.discard(station_id)

    def _drain_station(self, station_id: str) -> None:
        try:
            while not self._stop.is_set():
                try:
                    assignment = self.scheduler.next_delivery(station_id)
                except Exception:  # noqa: BLE001
                    return
                if assignment is None:
                    return
                result = self._deliver(assignment)
                if result.get("status") != DELIVERY_SIGNED:
                    # Retry pacing is owned by the service; wait for the next
                    # poll rather than hammering an unavailable desk.
                    return
        finally:
            with self._lock:
                self._inflight.discard(station_id)

    def _station_lock(self, station_id: str) -> threading.Lock:
        with self._lock:
            return self._station_locks.setdefault(station_id, threading.Lock())

    def _deliver(self, assignment: dict[str, Any]) -> dict[str, Any]:
        envelope = notification_envelope(assignment)
        outcome: dict[str, Any] = {
            "desk_epoch": assignment["desk_epoch"],
            "assignment_seq": assignment["assignment_seq"],
            "desk_id": assignment["desk_id"],
            "desk_url": assignment["desk_url"],
            "attempt_no": assignment["attempt_no"],
            "issued_wall_us": wall_us(),
        }
        try:
            outcome.update(self.transport(assignment["desk_url"], envelope))
        except Exception as exc:  # noqa: BLE001 - transport failures are retries
            outcome.update({"ok": False, "error": f"transport error: {exc}"})
        try:
            return self.scheduler.delivery_attempt_result(
                assignment["notification_id"], outcome
            )
        except Exception as exc:  # noqa: BLE001
            return {"status": "error", "error": str(exc)}

    # -- synchronous helper (demo / tests / operator "try now") ---------
    def deliver_once(self, station_id: str) -> Optional[dict[str, Any]]:
        """Attempt the station's oldest unsigned notification right now.

        Ignores the retry backoff but keeps the same assignment snapshot rules,
        so it is safe to use while the background poller is running.
        """

        with self._station_lock(station_id):
            assignment = self.scheduler.next_delivery(station_id, ignore_backoff=True)
            if assignment is None:
                return None
            return self._deliver(assignment)
