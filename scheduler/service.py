"""Domain service: rule versions, materialization, claiming and reporting.

Task identity
-------------
A task is uniquely identified by ``(station_id, check_id, local_date, slot)``.
``slot`` is 0 for the first (or only) firing of a local date and 1 for the
second firing of a repeated wall-clock hour.  Agreed UTC time and deadline are
*fields* of that identity, not part of it.

Freezing
--------
A materialized task is frozen when it is first claimed (and stays frozen when it
later completes or misses).  Frozen rows keep their UTC start, deadline, local
wall time and execution record forever: later rule versions never move,
duplicate or remove them.  Non-frozen rows are re-derived from the current
winning rule every time anything is materialized.  That is how a new rule can
move an unclaimed time, add an unclaimed second firing, or remove one.  An
unclaimed occurrence that misses its deadline is reported as ``missed`` but not
frozen: it was never dispatched, so a later rule may still re-schedule it.

Choosing the rule for a local date
----------------------------------
The winner is the version with the latest ``effective_local_date`` that is
<= that date; equal effective dates are broken by submission order (last wins).
Its weekday set alone decides whether the date fires.  If no version is
effective yet, the date is not scheduled at all.
"""

from __future__ import annotations

import json
import secrets
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .db import Database, from_us, to_us
from .timeutil import Rule, date_range, iso_utc, occurrences_for_rule, select_rule

UTC = timezone.utc

STATE_PENDING = "pending"
STATE_CLAIMED = "claimed"
STATE_COMPLETED = "completed"
STATE_MISSED = "missed"

CLOSED_OPEN = "open"
CLOSED_COMPLETED = "completed"
CLOSED_EXPIRED = "expired"
CLOSED_RELEASED = "released"

# Maintenance work orders
ORDER_WAITING = "waiting"
ORDER_STARTED = "started"
ORDER_COMPLETED = "completed"
ORDER_CANCELLED = "cancelled"

ROUND_ACTIVE = "active"
ROUND_QUALIFIED = "qualified"
ROUND_FAILED = "failed"
ROUND_SUPERSEDED = "superseded"
# A round whose station assembly, provisioning plan or in-place recall state
# changed after it started: its not-yet-accepted reports are dead.
ROUND_INVALIDATED = "invalidated"

TRIAL_QUALIFIED = "qualified"
TRIAL_FAILED = "failed"
TRIAL_OUTCOMES = (TRIAL_QUALIFIED, TRIAL_FAILED)

# Sensor registry / parts logistics
SENSOR_IN_STOCK = "in_stock"
SENSOR_INSTALLED = "installed"
SENSOR_QUARANTINED = "quarantined"
SENSOR_STATUSES = (SENSOR_IN_STOCK, SENSOR_INSTALLED, SENSOR_QUARANTINED)

RESERVATION_ACTIVE = "active"
RESERVATION_USED = "used"
RESERVATION_RELEASED = "released"
RESERVATION_LAPSED = "lapsed"

# Report delivery to duty desks
DELIVERY_ROUTINE = "routine_self_check"
DELIVERY_TRIAL = "maintenance_trial"
DELIVERY_CATEGORIES = (DELIVERY_ROUTINE, DELIVERY_TRIAL)
DELIVERY_PENDING = "pending"
DELIVERY_SIGNED = "signed"


class ApiError(Exception):
    """A domain error rendered as a JSON HTTP response."""

    def __init__(self, status_code: int, code: str, message: str, **details: Any):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details

    def body(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"error": {"code": self.code, "message": self.message}}
        if self.details:
            payload["error"]["details"] = self.details
        return payload


def fingerprint(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


@dataclass
class Settings:
    lease_seconds: int = 300
    ledger_lookback_days: int = 14
    ledger_horizon_days: int = 60
    clock: Optional[Callable[[], datetime]] = None

    def now(self) -> datetime:
        value = self.clock() if self.clock is not None else datetime.now(UTC)
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC)


def _rule_from_row(row) -> Rule:
    return Rule(
        rule_id=row["rule_id"],
        check_id=row["check_id"],
        station_id=row["station_id"],
        weekdays=tuple(json.loads(row["weekdays"])),
        local_hour=row["local_hour"],
        local_minute=row["local_minute"],
        duration_minutes=row["duration_minutes"],
        effective_local_date=date.fromisoformat(row["effective_local_date"]),
        submitted_at=from_us(row["submitted_us"]),
    )


def _wall(hour: int, minute: int) -> str:
    return f"{hour:02d}:{minute:02d}"


class Scheduler:
    def __init__(self, database: Database, settings: Optional[Settings] = None):
        self.db = database
        self.settings = settings or Settings()

    # ------------------------------------------------------------------
    # Clock
    # ------------------------------------------------------------------
    def now(self) -> datetime:
        return self.settings.now()

    # ------------------------------------------------------------------
    # Stations / checks
    # ------------------------------------------------------------------
    def add_station(self, station_id: str, name: str, tz_name: str) -> dict:
        try:
            ZoneInfo(tz_name)
        except (ZoneInfoNotFoundError, ValueError):
            raise ApiError(400, "invalid_timezone", f"unknown IANA timezone {tz_name!r}")
        with self.db.write() as conn:
            row = conn.execute(
                "SELECT station_id FROM stations WHERE station_id = ?", (station_id,)
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO stations (station_id, name, timezone, created_us)"
                    " VALUES (?, ?, ?, ?)",
                    (station_id, name, tz_name, to_us(self.now())),
                )
            else:
                conn.execute(
                    "UPDATE stations SET name = ?, timezone = ? WHERE station_id = ?",
                    (name, tz_name, station_id),
                )
        return self.get_station(station_id)

    def get_station(self, station_id: str) -> dict:
        with self.db.read() as conn:
            row = conn.execute(
                "SELECT * FROM stations WHERE station_id = ?", (station_id,)
            ).fetchone()
        if row is None:
            raise ApiError(404, "unknown_station", f"station {station_id!r} not found")
        return {"station_id": row["station_id"], "name": row["name"], "timezone": row["timezone"]}

    def list_stations(self) -> list[dict]:
        with self.db.read() as conn:
            rows = conn.execute("SELECT * FROM stations ORDER BY station_id").fetchall()
        return [
            {"station_id": r["station_id"], "name": r["name"], "timezone": r["timezone"]}
            for r in rows
        ]

    def zone(self, station_id: str) -> ZoneInfo:
        return ZoneInfo(self.get_station(station_id)["timezone"])

    def add_check(self, station_id: str, check_id: str, name: str) -> dict:
        self.get_station(station_id)
        with self.db.write() as conn:
            row = conn.execute(
                "SELECT check_id FROM checks WHERE station_id = ? AND check_id = ?",
                (station_id, check_id),
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO checks (station_id, check_id, name, created_us)"
                    " VALUES (?, ?, ?, ?)",
                    (station_id, check_id, name, to_us(self.now())),
                )
            else:
                conn.execute(
                    "UPDATE checks SET name = ? WHERE station_id = ? AND check_id = ?",
                    (name, station_id, check_id),
                )
        return {"station_id": station_id, "check_id": check_id, "name": name}

    def list_checks(self, station_id: str) -> list[dict]:
        self.get_station(station_id)
        with self.db.read() as conn:
            rows = conn.execute(
                "SELECT * FROM checks WHERE station_id = ? ORDER BY check_id", (station_id,)
            ).fetchall()
        return [
            {"station_id": r["station_id"], "check_id": r["check_id"], "name": r["name"]}
            for r in rows
        ]

    # ------------------------------------------------------------------
    # Rule versions (append-only)
    # ------------------------------------------------------------------
    def submit_rule(
        self,
        station_id: str,
        check_id: str,
        weekdays: Iterable[int],
        local_hour: int,
        local_minute: int,
        duration_minutes: int,
        effective_local_date: date,
    ) -> dict:
        zone = self.zone(station_id)
        weekdays = sorted({int(w) for w in weekdays})
        if not weekdays or any(w < 1 or w > 7 for w in weekdays):
            raise ApiError(400, "invalid_weekdays", "weekdays must be a non-empty subset of 1..7")
        if not (0 <= local_hour <= 23) or not (0 <= local_minute <= 59):
            raise ApiError(400, "invalid_local_time", "local time out of range")
        if duration_minutes <= 0:
            raise ApiError(400, "invalid_duration", "duration_minutes must be positive")

        now = self.now()
        now_us = to_us(now)
        with self.db.write() as conn:
            found = conn.execute(
                "SELECT check_id FROM checks WHERE station_id = ? AND check_id = ?",
                (station_id, check_id),
            ).fetchone()
            if found is None:
                raise ApiError(404, "unknown_check", f"check {check_id!r} not found")
            cur = conn.execute(
                "INSERT INTO rules (station_id, check_id, weekdays, local_hour, local_minute,"
                " duration_minutes, effective_local_date, submitted_us)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    station_id,
                    check_id,
                    json.dumps(weekdays),
                    local_hour,
                    local_minute,
                    duration_minutes,
                    effective_local_date.isoformat(),
                    now_us,
                ),
            )
            rule_id = int(cur.lastrowid)
            self._mark_missed_locked(conn, now_us)
            self._resync(conn, station_id, check_id, zone, now.astimezone(zone).date(), now_us)
            row = conn.execute("SELECT * FROM rules WHERE rule_id = ?", (rule_id,)).fetchone()
        return self._rule_json(row)

    def _rule_json(self, row) -> dict:
        return {
            "rule_id": row["rule_id"],
            "station_id": row["station_id"],
            "check_id": row["check_id"],
            "weekdays": json.loads(row["weekdays"]),
            "local_time": _wall(row["local_hour"], row["local_minute"]),
            "duration_minutes": row["duration_minutes"],
            "effective_local_date": row["effective_local_date"],
            "submitted_at": iso_utc(from_us(row["submitted_us"])),
        }

    def list_rules(self, station_id: str, check_id: Optional[str] = None) -> list[dict]:
        self.get_station(station_id)
        sql = "SELECT * FROM rules WHERE station_id = ?"
        args: list[Any] = [station_id]
        if check_id is not None:
            sql += " AND check_id = ?"
            args.append(check_id)
        sql += " ORDER BY rule_id"
        with self.db.read() as conn:
            rows = conn.execute(sql, args).fetchall()
        return [self._rule_json(r) for r in rows]

    def _rules(self, conn, station_id: str, check_id: Optional[str] = None) -> list[Rule]:
        sql = "SELECT * FROM rules WHERE station_id = ?"
        args: list[Any] = [station_id]
        if check_id is not None:
            sql += " AND check_id = ?"
            args.append(check_id)
        return [_rule_from_row(r) for r in conn.execute(sql, args).fetchall()]

    # ------------------------------------------------------------------
    # Materialization
    # ------------------------------------------------------------------
    def _resync(
        self,
        conn,
        station_id: str,
        check_id: str,
        zone: ZoneInfo,
        today: date,
        now_us: int,
    ) -> None:
        rules = self._rules(conn, station_id, check_id)
        start = today - timedelta(days=self.settings.ledger_lookback_days)
        end = today + timedelta(days=self.settings.ledger_horizon_days)

        existing = {
            (r["local_date"], r["slot"]): r
            for r in conn.execute(
                "SELECT * FROM tasks WHERE station_id = ? AND check_id = ?",
                (station_id, check_id),
            ).fetchall()
        }

        def spec_for(rule: Rule, d: date, slot: int):
            for occ in occurrences_for_rule(rule, zone, d):
                if occ.skipped or occ.slot != slot:
                    continue
                return (
                    to_us(occ.utc_start),
                    to_us(occ.deadline),
                    rule.local_hour,
                    rule.local_minute,
                    rule.rule_id,
                )
            return None

        desired: dict[tuple[str, int], tuple[int, int, int, int, int]] = {}
        for d in date_range(start, end):
            rule = select_rule(rules, d)
            if rule is None:
                continue
            for occ in occurrences_for_rule(rule, zone, d):
                if occ.skipped:
                    continue
                desired[(d.isoformat(), occ.slot)] = (
                    to_us(occ.utc_start),
                    to_us(occ.deadline),
                    rule.local_hour,
                    rule.local_minute,
                    rule.rule_id,
                )
        # Non-frozen rows outside the materialization window (e.g. a long
        # deadline from an earlier horizon) are re-derived for their own date,
        # never deleted just because the window moved on.
        for key, row in existing.items():
            if row["frozen"] or key in desired:
                continue
            d = date.fromisoformat(row["local_date"])
            rule = select_rule(rules, d)
            spec = spec_for(rule, d, row["slot"]) if rule is not None else None
            if spec is not None:
                desired[key] = spec

        for key, row in existing.items():
            if row["frozen"] or key in desired:
                continue
            conn.execute("DELETE FROM tasks WHERE task_id = ?", (row["task_id"],))

        for (local_date_str, slot), (utc_us, deadline_us, hour, minute, rule_id) in desired.items():
            row = existing.get((local_date_str, slot))
            if row is not None and row["frozen"]:
                continue
            # Unclaimed rows are never frozen by missing their deadline: a later
            # rule version may still move or remove them.  Only a claim freezes.
            missed = deadline_us <= now_us
            state = STATE_MISSED if missed else STATE_PENDING
            if row is None:
                conn.execute(
                    "INSERT INTO tasks (station_id, check_id, local_date, slot, utc_start_us,"
                    " deadline_us, local_hour, local_minute, rule_id, state, frozen, created_us)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)",
                    (
                        station_id,
                        check_id,
                        local_date_str,
                        slot,
                        utc_us,
                        deadline_us,
                        hour,
                        minute,
                        rule_id,
                        state,
                        now_us,
                    ),
                )
            else:
                conn.execute(
                    "UPDATE tasks SET utc_start_us = ?, deadline_us = ?, local_hour = ?,"
                    " local_minute = ?, rule_id = ?, state = ? WHERE task_id = ?",
                    (
                        utc_us,
                        deadline_us,
                        hour,
                        minute,
                        rule_id,
                        state,
                        row["task_id"],
                    ),
                )

    def _sync_station(self, conn, station_id: str, zone: ZoneInfo, now_us: int) -> None:
        today = from_us(now_us).astimezone(zone).date()
        for row in conn.execute(
            "SELECT check_id FROM checks WHERE station_id = ?", (station_id,)
        ).fetchall():
            self._resync(conn, station_id, row["check_id"], zone, today, now_us)

    def _mark_missed_locked(self, conn, now_us: int) -> None:
        """Expire leases and declare overdue tasks missed.

        Both right endpoints are exclusive: a lease is dead at ``now >=
        lease_until`` and a task is missed at ``now >= deadline``.
        """

        conn.execute(
            "UPDATE attempts SET closed = ?, closed_us = ? WHERE closed = ? AND lease_until_us <= ?",
            (CLOSED_EXPIRED, now_us, CLOSED_OPEN, now_us),
        )
        # A task past its deadline is missed.  It is *not* frozen here: only a
        # claim freezes a task.  An unclaimed missed occurrence may still be
        # moved by a new rule version, in which case its state is recomputed
        # from the new deadline during resync.
        conn.execute(
            "UPDATE tasks SET state = ? WHERE state IN (?, ?) AND deadline_us <= ?",
            (STATE_MISSED, STATE_PENDING, STATE_CLAIMED, now_us),
        )
        # A missed task must not keep an open lease even if the lease's own end
        # has not been reached (it is capped at the deadline, so normally both
        # coincide).
        conn.execute(
            "UPDATE attempts SET closed = ?, closed_us = ? WHERE closed = ? AND task_id IN"
            " (SELECT task_id FROM tasks WHERE state = ?)",
            (CLOSED_EXPIRED, now_us, CLOSED_OPEN, STATE_MISSED),
        )

    # ------------------------------------------------------------------
    # Execution table
    # ------------------------------------------------------------------
    def ledger(
        self,
        station_id: str,
        start: date,
        end: date,
        check_id: Optional[str] = None,
    ) -> dict:
        zone = self.zone(station_id)
        if end < start:
            raise ApiError(400, "invalid_range", "end_date precedes start_date")
        if (end - start).days > 366:
            raise ApiError(400, "invalid_range", "range larger than 366 days")

        now = self.now()
        now_us = to_us(now)
        with self.db.write() as conn:
            if check_id is not None:
                found = conn.execute(
                    "SELECT check_id FROM checks WHERE station_id = ? AND check_id = ?",
                    (station_id, check_id),
                ).fetchone()
                if found is None:
                    raise ApiError(404, "unknown_check", f"check {check_id!r} not found")
            self._mark_missed_locked(conn, now_us)
            self._sync_station(conn, station_id, zone, now_us)

            rules = self._rules(conn, station_id, check_id)
            sql = "SELECT * FROM tasks WHERE station_id = ? AND local_date >= ? AND local_date <= ?"
            args: list[Any] = [station_id, start.isoformat(), end.isoformat()]
            if check_id is not None:
                sql += " AND check_id = ?"
                args.append(check_id)
            sql += " ORDER BY local_date, check_id, slot"
            task_rows = conn.execute(sql, args).fetchall()
            tasks = {(r["check_id"], r["local_date"], r["slot"]): r for r in task_rows}
            attempts_by_task: dict[int, list] = {}
            if task_rows:
                marks = ",".join("?" for _ in task_rows)
                for a in conn.execute(
                    f"SELECT * FROM attempts WHERE task_id IN ({marks}) ORDER BY attempt_id",
                    [r["task_id"] for r in task_rows],
                ).fetchall():
                    attempts_by_task.setdefault(a["task_id"], []).append(a)
            check_rows = conn.execute(
                "SELECT check_id, name FROM checks WHERE station_id = ?"
                + (" AND check_id = ?" if check_id is not None else "")
                + " ORDER BY check_id",
                ([station_id, check_id] if check_id is not None else [station_id]),
            ).fetchall()

        checks_info = {r["check_id"]: r["name"] for r in check_rows}
        entries: list[dict] = []
        emitted: set[int] = set()

        for cid in checks_info:
            per_check = [r for r in rules if r.check_id == cid]
            for d in date_range(start, end):
                rule = select_rule(per_check, d)
                if rule is None:
                    continue
                for occ in occurrences_for_rule(rule, zone, d):
                    row = tasks.get((cid, d.isoformat(), occ.slot))
                    if occ.skipped:
                        if row is not None and row["frozen"]:
                            entries.append(self._entry(row, attempts_by_task, checks_info, now_us))
                            emitted.add(row["task_id"])
                        else:
                            entries.append(
                                {
                                    "check_id": cid,
                                    "check_name": checks_info[cid],
                                    "local_date": d.isoformat(),
                                    "occurrence_no": occ.slot + 1,
                                    "local_wall_time": _wall(rule.local_hour, rule.local_minute),
                                    "agreed_utc_time": None,
                                    "deadline_utc": None,
                                    "status": "skipped",
                                    "reason": "local_time_nonexistent",
                                    "task_id": None,
                                    "rule_id": rule.rule_id,
                                    "detached_from_current_rule": False,
                                    "waiting_for_reclaim": False,
                                    "attempts": [],
                                    "accepted_report": None,
                                }
                            )
                        continue
                    if row is not None:
                        entries.append(self._entry(row, attempts_by_task, checks_info, now_us))
                        emitted.add(row["task_id"])
                    else:
                        # Beyond the materialized window: still show the plan.
                        entries.append(
                            {
                                "check_id": cid,
                                "check_name": checks_info[cid],
                                "local_date": d.isoformat(),
                                "occurrence_no": occ.slot + 1,
                                "local_wall_time": _wall(rule.local_hour, rule.local_minute),
                                "agreed_utc_time": iso_utc(occ.utc_start),
                                "deadline_utc": iso_utc(occ.deadline),
                                "status": STATE_MISSED
                                if to_us(occ.deadline) <= now_us
                                else STATE_PENDING,
                                "task_id": None,
                                "rule_id": rule.rule_id,
                                "detached_from_current_rule": False,
                                "waiting_for_reclaim": False,
                                "attempts": [],
                                "accepted_report": None,
                            }
                        )

        # Frozen history whose date/slot the current rules no longer produce.
        for row in task_rows:
            if row["task_id"] in emitted or not row["frozen"]:
                continue
            entry = self._entry(row, attempts_by_task, checks_info, now_us)
            entry["detached_from_current_rule"] = True
            entries.append(entry)

        entries.sort(
            key=lambda e: (e["local_date"], e["check_id"], e["occurrence_no"], e["task_id"] or 0)
        )
        return {
            "station_id": station_id,
            "timezone": self.get_station(station_id)["timezone"],
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "generated_at": iso_utc(now),
            "entries": entries,
        }

    def _entry(self, row, attempts_by_task, checks_info, now_us: int) -> dict:
        attempts = attempts_by_task.get(row["task_id"], [])
        accepted = None
        for a in attempts:
            if a["closed"] == CLOSED_COMPLETED:
                accepted = {
                    "attempt_id": a["attempt_id"],
                    "attempt_no": a["attempt_no"],
                    "report_id": a["report_id"],
                    "completed_at": iso_utc(from_us(a["closed_us"])),
                    "result": json.loads(a["result_json"]),
                }
                break
        latest = max((a["attempt_no"] for a in attempts), default=0)
        latest_attempt = next((a for a in attempts if a["attempt_no"] == latest), None)
        waiting = bool(
            row["state"] == STATE_CLAIMED
            and latest_attempt is not None
            and latest_attempt["closed"] in (CLOSED_EXPIRED, CLOSED_RELEASED)
            and now_us < row["deadline_us"]
        )
        return {
            "check_id": row["check_id"],
            "check_name": checks_info.get(row["check_id"]),
            "local_date": row["local_date"],
            "occurrence_no": row["slot"] + 1,
            "local_wall_time": _wall(row["local_hour"], row["local_minute"]),
            "agreed_utc_time": iso_utc(from_us(row["utc_start_us"])),
            "deadline_utc": iso_utc(from_us(row["deadline_us"])),
            "status": row["state"],
            "task_id": row["task_id"],
            "rule_id": row["rule_id"],
            "detached_from_current_rule": False,
            "waiting_for_reclaim": waiting,
            "attempts": [
                {
                    "attempt_id": a["attempt_id"],
                    "attempt_no": a["attempt_no"],
                    "executor_id": a["executor_id"],
                    "granted_at": iso_utc(from_us(a["granted_us"])),
                    "lease_until": iso_utc(from_us(a["lease_until_us"])),
                    "closed": a["closed"],
                }
                for a in attempts
            ],
            "accepted_report": accepted,
        }

    # ------------------------------------------------------------------
    # Claim
    # ------------------------------------------------------------------
    def claim(
        self,
        station_id: str,
        request_id: str,
        executor_id: Optional[str] = None,
        lease_seconds: Optional[int] = None,
    ) -> dict:
        if not request_id:
            raise ApiError(400, "missing_request_id", "request_id is required")
        zone = self.zone(station_id)
        request_fingerprint = fingerprint(
            {
                "station_id": station_id,
                "executor_id": executor_id,
                "lease_seconds": lease_seconds,
            }
        )
        lease = self.settings.lease_seconds if lease_seconds is None else int(lease_seconds)
        if lease <= 0:
            raise ApiError(400, "invalid_lease", "lease_seconds must be positive")

        now = self.now()
        now_us = to_us(now)
        with self.db.write() as conn:
            previous = conn.execute(
                "SELECT * FROM claims WHERE request_id = ?", (request_id,)
            ).fetchone()
            if previous is not None:
                if previous["fingerprint"] != request_fingerprint:
                    raise ApiError(
                        409,
                        "request_id_conflict",
                        "request_id was already used with different request content",
                    )
                return {
                    "request_id": request_id,
                    "replayed": True,
                    **json.loads(previous["response_json"]),
                }

            self._mark_missed_locked(conn, now_us)
            self._sync_station(conn, station_id, zone, now_us)

            # The station's device runs one self-check at a time: while any
            # lease of this station is still valid, no new claim is handed out.
            busy = conn.execute(
                "SELECT 1 FROM attempts a JOIN tasks t ON t.task_id = a.task_id"
                " WHERE t.station_id = ? AND a.closed = ? AND a.lease_until_us > ? LIMIT 1",
                (station_id, CLOSED_OPEN, now_us),
            ).fetchone()
            # Maintenance work orders suppress *new* routine claims.  Existing
            # valid leases stay untouched: they can still be reported, released
            # or expire normally.  The gate is evaluated inside the same
            # BEGIN IMMEDIATE transaction as the grant, so a claim and a work
            # order submission can never interleave.
            blocked_by = self._dispatch_block_locked(conn, station_id)
            response: dict[str, Any] = {
                "claim": None,
                "observed_at": iso_utc(now),
                "dispatch_hold": blocked_by,
            }
            if busy is None and blocked_by is None:
                candidate = conn.execute(
                    "SELECT t.* FROM tasks t WHERE t.station_id = ?"
                    " AND t.state IN (?, ?)"
                    " AND t.utc_start_us <= ? AND t.deadline_us > ?"
                    " AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.task_id = t.task_id"
                    "   AND a.closed = ? AND a.lease_until_us > ?)"
                    " ORDER BY t.utc_start_us, t.check_id, t.slot LIMIT 1",
                    (
                        station_id,
                        STATE_PENDING,
                        STATE_CLAIMED,
                        now_us,
                        now_us,
                        CLOSED_OPEN,
                        now_us,
                    ),
                ).fetchone()
                if candidate is not None:
                    lease_until_us = min(now_us + lease * 1_000_000, candidate["deadline_us"])
                    attempt_no = int(
                        conn.execute(
                            "SELECT COALESCE(MAX(attempt_no), 0) AS n FROM attempts"
                            " WHERE task_id = ?",
                            (candidate["task_id"],),
                        ).fetchone()["n"]
                    ) + 1
                    token = secrets.token_urlsafe(32)
                    cur = conn.execute(
                        "INSERT INTO attempts (task_id, attempt_no, token, executor_id,"
                        " granted_us, lease_until_us, closed) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (
                            candidate["task_id"],
                            attempt_no,
                            token,
                            executor_id,
                            now_us,
                            lease_until_us,
                            CLOSED_OPEN,
                        ),
                    )
                    attempt_id = int(cur.lastrowid)
                    conn.execute(
                        "UPDATE tasks SET state = ?, frozen = 1 WHERE task_id = ?",
                        (STATE_CLAIMED, candidate["task_id"]),
                    )
                    task = conn.execute(
                        "SELECT * FROM tasks WHERE task_id = ?", (candidate["task_id"],)
                    ).fetchone()
                    check = conn.execute(
                        "SELECT name FROM checks WHERE station_id = ? AND check_id = ?",
                        (station_id, task["check_id"]),
                    ).fetchone()
                    response["claim"] = {
                        "task_id": task["task_id"],
                        "station_id": station_id,
                        "check_id": task["check_id"],
                        "check_name": check["name"] if check else None,
                        "local_date": task["local_date"],
                        "occurrence_no": task["slot"] + 1,
                        "local_wall_time": _wall(task["local_hour"], task["local_minute"]),
                        "agreed_utc_time": iso_utc(from_us(task["utc_start_us"])),
                        "deadline_utc": iso_utc(from_us(task["deadline_us"])),
                        "attempt_id": attempt_id,
                        "attempt_no": attempt_no,
                        "attempt_token": token,
                        "granted_at": iso_utc(from_us(now_us)),
                        "lease_until": iso_utc(from_us(lease_until_us)),
                    }
            conn.execute(
                "INSERT INTO claims (request_id, fingerprint, task_id, attempt_id,"
                " response_json, created_us) VALUES (?, ?, ?, ?, ?, ?)",
                (
                    request_id,
                    request_fingerprint,
                    response["claim"]["task_id"] if response["claim"] else None,
                    response["claim"]["attempt_id"] if response["claim"] else None,
                    json.dumps(response, sort_keys=True),
                    now_us,
                ),
            )
            return {"request_id": request_id, "replayed": False, **response}

    # ------------------------------------------------------------------
    # Completion report
    # ------------------------------------------------------------------
    def report(
        self,
        station_id: str,
        task_id: int,
        attempt_token: str,
        report_id: str,
        result: Any,
    ) -> dict:
        if not report_id:
            raise ApiError(400, "missing_report_id", "report_id is required")
        if result is None:
            raise ApiError(400, "missing_result", "result is required")
        report_fingerprint = fingerprint(
            {"task_id": task_id, "attempt_token": attempt_token, "result": result}
        )
        now = self.now()
        now_us = to_us(now)

        with self.db.write() as conn:
            previous = conn.execute(
                "SELECT * FROM reports WHERE report_id = ?", (report_id,)
            ).fetchone()
            if previous is not None:
                if previous["fingerprint"] != report_fingerprint:
                    raise ApiError(
                        409,
                        "report_id_conflict",
                        "report_id was already accepted with different content",
                    )
                return {"replayed": True, **json.loads(previous["response_json"])}

            # Bring lease and missed state up to date before validating.
            self._mark_missed_locked(conn, now_us)

            task = conn.execute(
                "SELECT * FROM tasks WHERE station_id = ? AND task_id = ?",
                (station_id, task_id),
            ).fetchone()
            if task is None:
                raise ApiError(404, "unknown_task", f"task {task_id} not found on station")
            if task["state"] == STATE_COMPLETED:
                raise ApiError(409, "already_completed", "task is already completed")
            if task["state"] == STATE_MISSED or now_us >= task["deadline_us"]:
                raise ApiError(409, "task_missed", "task deadline reached; recorded as missed")

            attempt = conn.execute(
                "SELECT * FROM attempts WHERE task_id = ? AND token = ?",
                (task_id, attempt_token),
            ).fetchone()
            if attempt is None:
                raise ApiError(404, "unknown_attempt", "attempt token does not match this task")
            if attempt["closed"] == CLOSED_COMPLETED:
                raise ApiError(
                    409, "already_completed", "this task was already completed by another report"
                )
            if attempt["closed"] != CLOSED_OPEN:
                raise ApiError(
                    409, "lease_expired", "lease expired; the task must be claimed again"
                )
            latest = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) AS n FROM attempts WHERE task_id = ?",
                (task_id,),
            ).fetchone()["n"]
            if attempt["attempt_no"] != latest:
                raise ApiError(409, "stale_attempt", "a newer claim superseded this attempt")
            if now_us >= attempt["lease_until_us"]:
                raise ApiError(409, "lease_expired", "lease right endpoint reached; claim again")

            encoded = json.dumps(result, sort_keys=True)
            conn.execute(
                "UPDATE attempts SET closed = ?, closed_us = ?, result_json = ?, report_id = ?"
                " WHERE attempt_id = ?",
                (CLOSED_COMPLETED, now_us, encoded, report_id, attempt["attempt_id"]),
            )
            conn.execute(
                "UPDATE tasks SET state = ?, result_json = ?, completed_us = ? WHERE task_id = ?",
                (STATE_COMPLETED, encoded, now_us, task_id),
            )
            response = {
                "task_id": task_id,
                "station_id": station_id,
                "check_id": task["check_id"],
                "local_date": task["local_date"],
                "occurrence_no": task["slot"] + 1,
                "status": STATE_COMPLETED,
                "attempt_id": attempt["attempt_id"],
                "attempt_no": attempt["attempt_no"],
                "report_id": report_id,
                "accepted_at": iso_utc(from_us(now_us)),
                "result": result,
            }
            conn.execute(
                "INSERT INTO reports (report_id, fingerprint, task_id, attempt_id,"
                " response_json, created_us) VALUES (?, ?, ?, ?, ?, ?)",
                (
                    report_id,
                    report_fingerprint,
                    task_id,
                    attempt["attempt_id"],
                    json.dumps(response, sort_keys=True),
                    now_us,
                ),
            )
            self._enqueue_delivery_locked(
                conn,
                station_id=station_id,
                category=DELIVERY_ROUTINE,
                report_id=report_id,
                adopted_us=now_us,
                payload={
                    "category": DELIVERY_ROUTINE,
                    "station_id": station_id,
                    "check_id": task["check_id"],
                    "task_id": task_id,
                    "occurrence_no": task["slot"] + 1,
                    "local_date": task["local_date"],
                    "attempt_no": attempt["attempt_no"],
                    "report_id": report_id,
                    "accepted_at": response["accepted_at"],
                    "result": result,
                },
            )
            return {"replayed": False, **response}

    # ------------------------------------------------------------------
    # Voluntary release (frees the station's device early)
    # ------------------------------------------------------------------
    def release(self, station_id: str, task_id: int, attempt_token: str) -> dict:
        """Hand a lease back before its lease end.

        Only the *current* valid claim can release.  A token that has already
        expired (or been superseded) cannot clear the occupancy of a later
        attempt.  Releasing returns the task to wait-for-reclaim, so the same
        task id can be claimed again with a fresh token.
        """

        now = self.now()
        now_us = to_us(now)
        with self.db.write() as conn:
            self._mark_missed_locked(conn, now_us)
            task = conn.execute(
                "SELECT * FROM tasks WHERE station_id = ? AND task_id = ?",
                (station_id, task_id),
            ).fetchone()
            if task is None:
                raise ApiError(404, "unknown_task", f"task {task_id} not found on station")
            attempt = conn.execute(
                "SELECT * FROM attempts WHERE task_id = ? AND token = ?",
                (task_id, attempt_token),
            ).fetchone()
            if attempt is None:
                raise ApiError(404, "unknown_attempt", "attempt token does not match this task")
            if attempt["closed"] != CLOSED_OPEN:
                raise ApiError(
                    409,
                    "lease_expired",
                    "lease is not valid (expired, completed or superseded)",
                )
            latest = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) AS n FROM attempts WHERE task_id = ?",
                (task_id,),
            ).fetchone()["n"]
            if attempt["attempt_no"] != latest:
                raise ApiError(409, "stale_attempt", "a newer claim superseded this attempt")
            if now_us >= attempt["lease_until_us"]:
                raise ApiError(409, "lease_expired", "lease right endpoint reached")
            if task["state"] == STATE_MISSED or now_us >= task["deadline_us"]:
                raise ApiError(409, "task_missed", "task deadline reached; recorded as missed")

            conn.execute(
                "UPDATE attempts SET closed = ?, closed_us = ? WHERE attempt_id = ?",
                (CLOSED_RELEASED, now_us, attempt["attempt_id"]),
            )
            conn.execute(
                "UPDATE tasks SET state = ? WHERE task_id = ?", (STATE_CLAIMED, task_id)
            )
            return {
                "task_id": task_id,
                "station_id": station_id,
                "attempt_id": attempt["attempt_id"],
                "attempt_no": attempt["attempt_no"],
                "released_at": iso_utc(from_us(now_us)),
                "status": "waiting_for_reclaim",
            }

    # ------------------------------------------------------------------
    # Single task view
    # ------------------------------------------------------------------
    def get_task(self, station_id: str, task_id: int) -> dict:
        zone = self.zone(station_id)
        now_us = to_us(self.now())
        with self.db.write() as conn:
            self._mark_missed_locked(conn, now_us)
            self._sync_station(conn, station_id, zone, now_us)
            row = conn.execute(
                "SELECT * FROM tasks WHERE station_id = ? AND task_id = ?",
                (station_id, task_id),
            ).fetchone()
            if row is None:
                raise ApiError(404, "unknown_task", f"task {task_id} not found on station")
            attempts = conn.execute(
                "SELECT * FROM attempts WHERE task_id = ? ORDER BY attempt_id", (task_id,)
            ).fetchall()
            check = conn.execute(
                "SELECT name FROM checks WHERE station_id = ? AND check_id = ?",
                (station_id, row["check_id"]),
            ).fetchone()
        entry = self._entry(
            row, {task_id: list(attempts)}, {row["check_id"]: check["name"]}, now_us
        )
        entry["executor_result"] = (
            json.loads(row["result_json"]) if row["result_json"] is not None else None
        )
        entry["completed_at"] = (
            iso_utc(from_us(row["completed_us"])) if row["completed_us"] else None
        )
        return entry

    # ------------------------------------------------------------------
    # Maintenance work orders
    # ------------------------------------------------------------------
    #
    # Lifecycle
    # ---------
    # waiting -> started -> completed
    #     \-> cancelled (waiting only)
    #
    # * Submitting an order for a station set immediately stops *new* routine
    #   claims on those stations.  Leases that were already valid keep working
    #   and reserve the station for their whole lease (as the single-device
    #   rule always did).
    # * start requires every station to be free: no valid routine lease and no
    #   earlier order (submitted earlier, not cancelled) still holding it.
    #   All checks and the transition run in one BEGIN IMMEDIATE transaction,
    #   so the whole group is granted atomically or the order keeps waiting.
    # * After start each station is handed back only by a qualified trial-run
    #   round.  While an active order still holds a station, routine claims stay
    #   suppressed; once the last one is handed back it is released.

    def _recalled_in_place_locked(self, conn, station_id: str) -> list[dict]:
        """Recalled-batch sensors still physically installed at the station."""

        rows = conn.execute(
            "SELECT a.position, a.serial, a.batch_id FROM assembly a"
            " JOIN batches b ON b.batch_id = a.batch_id"
            " WHERE a.station_id = ? AND b.recalled_us IS NOT NULL"
            " ORDER BY a.position",
            (station_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def _dispatch_block_locked(self, conn, station_id: str) -> Optional[dict]:
        """Return the active hold suppressing routine dispatch, if any.

        A work order hold is reported first; a station with recalled parts
        still in place is held even with no work order at all.  Existing
        valid leases are unaffected either way: only *new* claims stop.
        """

        row = conn.execute(
            "SELECT w.order_seq, w.work_order_id, w.status, s.returned_us"
            " FROM work_order_stations s"
            " JOIN work_orders w ON w.work_order_id = s.work_order_id"
            " WHERE s.station_id = ?"
            " AND ((w.status = ? AND s.returned_us IS NULL) OR w.status = ?)"
            " ORDER BY w.order_seq LIMIT 1",
            (station_id, ORDER_STARTED, ORDER_WAITING),
        ).fetchone()
        recalled = self._recalled_in_place_locked(conn, station_id)
        if row is not None:
            if row["status"] == ORDER_WAITING:
                reason = "work_order_waiting"
            else:
                reason = "work_order_maintenance"
            hold: dict[str, Any] = {
                "work_order_id": row["work_order_id"],
                "status": row["status"],
                "reason": reason,
            }
            if recalled:
                hold["recalled_parts"] = recalled
            return hold
        if recalled:
            return {
                "work_order_id": None,
                "status": None,
                "reason": "recalled_part_installed",
                "recalled_parts": recalled,
            }
        return None

    def dispatch_hold(self, station_id: str) -> dict:
        """Whether this station's routine dispatch is paused, and why."""

        self.get_station(station_id)
        with self.db.read() as conn:
            hold = self._dispatch_block_locked(conn, station_id)
            recalled = self._recalled_in_place_locked(conn, station_id)
        return {
            "station_id": station_id,
            "routine_dispatch_paused": hold is not None,
            "work_order_id": hold["work_order_id"] if hold else None,
            "work_order_status": hold["status"] if hold else None,
            "reason": hold["reason"] if hold else None,
            "recalled_parts": recalled,
        }

    @staticmethod
    def _order_fingerprint(station_ids: Iterable[str]) -> str:
        # Idempotency is keyed on the work order id *and the station set* only:
        # a different description under the same id is still the same order.
        return fingerprint({"stations": sorted(set(station_ids))})

    def _active_order_for_station_locked(self, conn, station_id: str, now_us: int):
        """Earlier non-cancelled order still holding this station, if any.

        A started order holds a station only until that station is handed back;
        an order that is still waiting has handed back nothing and therefore
        holds every station in its set.
        """

        return conn.execute(
            "SELECT w.* FROM work_order_stations s"
            " JOIN work_orders w ON w.work_order_id = s.work_order_id"
            " WHERE s.station_id = ?"
            " AND (w.status = ? OR (w.status = ? AND s.returned_us IS NULL))"
            " ORDER BY w.order_seq LIMIT 1",
            (station_id, ORDER_WAITING, ORDER_STARTED),
        ).fetchone()

    def _order_blockers_locked(self, conn, order_row, now_us: int) -> list[dict]:
        blockers: list[dict] = []
        stations = conn.execute(
            "SELECT station_id, returned_us FROM work_order_stations"
            " WHERE work_order_id = ? ORDER BY position",
            (order_row["work_order_id"],),
        ).fetchall()
        for station in stations:
            sid = station["station_id"]
            # Provisioning gate: every planned position of this order must
            # currently hold a usable (active) stock reservation.  A
            # reservation lapsed by a recall must be re-provisioned first.
            unprovisioned = self._unprovisioned_positions_locked(
                conn, order_row["work_order_id"], sid
            )
            if unprovisioned:
                blockers.append(
                    {
                        "station_id": sid,
                        "reason": "parts_not_provisioned",
                        "positions": unprovisioned,
                    }
                )
            active = conn.execute(
                "SELECT 1 FROM attempts a JOIN tasks t ON t.task_id = a.task_id"
                " WHERE t.station_id = ? AND a.closed = ? AND a.lease_until_us > ? LIMIT 1",
                (sid, CLOSED_OPEN, now_us),
            ).fetchone()
            if active is not None:
                blockers.append({"station_id": sid, "reason": "active_routine_lease"})
                continue
            earlier = self._active_order_for_station_locked(conn, sid, now_us)
            if earlier is not None and earlier["order_seq"] < order_row["order_seq"]:
                blockers.append(
                    {
                        "station_id": sid,
                        "reason": "earlier_work_order",
                        "work_order_id": earlier["work_order_id"],
                    }
                )
        return blockers

    @staticmethod
    def _latest_reservation_state_sql() -> str:
        # State of the newest reservation for a planned position, or ''.
        return (
            "COALESCE((SELECT r.state FROM part_reservations r"
            " WHERE r.work_order_id = p.work_order_id"
            " AND r.station_id = p.station_id AND r.position = p.position"
            " ORDER BY r.reservation_id DESC LIMIT 1), '')"
        )

    def _unprovisioned_positions_locked(
        self, conn, work_order_id: str, station_id: str
    ) -> list[str]:
        """Planned positions of this order/station without an active reservation."""

        rows = conn.execute(
            "SELECT p.position FROM work_order_parts p"
            " WHERE p.work_order_id = ? AND p.station_id = ?"
            f" AND {self._latest_reservation_state_sql()} != ?"
            " ORDER BY p.position",
            (work_order_id, station_id, RESERVATION_ACTIVE),
        ).fetchall()
        return [r["position"] for r in rows]

    def _uninstalled_positions_locked(
        self, conn, work_order_id: str, station_id: str
    ) -> list[str]:
        """Planned positions of this order/station not yet installed.

        A position counts as installed exactly when its *latest* reservation
        was consumed by an installation (state ``used``); a re-provisioned
        position must be installed again before the station may trial.
        """

        rows = conn.execute(
            "SELECT p.position FROM work_order_parts p"
            " WHERE p.work_order_id = ? AND p.station_id = ?"
            f" AND {self._latest_reservation_state_sql()} != ?"
            " ORDER BY p.position",
            (work_order_id, station_id, RESERVATION_USED),
        ).fetchall()
        return [r["position"] for r in rows]

    def _order_stations_locked(self, conn, order_row) -> list[dict]:
        rows = conn.execute(
            "SELECT s.station_id, s.position, s.returned_us,"
            " (SELECT COUNT(*) FROM work_order_reports r"
            "   WHERE r.work_order_id = s.work_order_id"
            "     AND r.station_id = s.station_id) AS report_count"
            " FROM work_order_stations s WHERE s.work_order_id = ?"
            " ORDER BY s.position",
            (order_row["work_order_id"],),
        ).fetchall()
        result = []
        for row in rows:
            if order_row["status"] == ORDER_STARTED:
                returned = row["returned_us"] is not None
            elif order_row["status"] == ORDER_COMPLETED:
                returned = True
            else:
                returned = False
            rounds = conn.execute(
                "SELECT * FROM work_order_rounds WHERE work_order_id = ? AND station_id = ?"
                " ORDER BY round_no",
                (order_row["work_order_id"], row["station_id"]),
            ).fetchall()
            current = next((r for r in rounds if r["state"] == ROUND_ACTIVE), None)
            parts = self._parts_view_locked(
                conn, order_row["work_order_id"], row["station_id"]
            )
            result.append(
                {
                    "station_id": row["station_id"],
                    "returned": returned,
                    "returned_at": iso_utc(from_us(row["returned_us"]))
                    if row["returned_us"]
                    else None,
                    "reports": row["report_count"],
                    "current_round": self._round_json(current) if current else None,
                    "rounds": [self._round_json(r) for r in rounds],
                    "parts": [
                        {
                            "position": p["position"],
                            "batch_id": p["batch_id"],
                            "batch_recalled": p["batch_recalled"],
                            "state": p["state"],
                            "serial": p["installed"]["serial"] if p["installed"] else None,
                        }
                        for p in parts
                    ],
                }
            )
        return result

    def _round_json(self, row) -> dict:
        return {
            "round_id": row["round_id"],
            "round_no": row["round_no"],
            "state": row["state"],
            "started_at": iso_utc(from_us(row["started_us"])),
            "decided_at": iso_utc(from_us(row["decided_us"])) if row["decided_us"] else None,
            "accepted_report_id": row["accepted_report_id"],
        }

    def _order_json_locked(self, conn, order_row) -> dict:
        stations = self._order_stations_locked(conn, order_row)
        return {
            "work_order_id": order_row["work_order_id"],
            "stations": json.loads(order_row["stations_json"]),
            "description": order_row["description"],
            "status": order_row["status"],
            "submitted_at": iso_utc(from_us(order_row["submitted_us"])),
            "start_requested_at": iso_utc(from_us(order_row["start_requested_us"]))
            if order_row["start_requested_us"]
            else None,
            "started_at": iso_utc(from_us(order_row["started_us"]))
            if order_row["started_us"]
            else None,
            "cancelled_at": iso_utc(from_us(order_row["cancelled_us"]))
            if order_row["cancelled_us"]
            else None,
            "completed_at": iso_utc(from_us(order_row["completed_us"]))
            if order_row["completed_us"]
            else None,
            "stations_detail": stations,
        }

    def submit_work_order(
        self,
        work_order_id: str,
        station_ids: Iterable[str],
        description: Optional[str] = None,
    ) -> dict:
        if not work_order_id:
            raise ApiError(400, "missing_work_order_id", "work_order_id is required")
        stations = sorted({str(s) for s in station_ids})
        if not stations:
            raise ApiError(400, "missing_stations", "at least one station is required")
        for sid in stations:
            self.get_station(sid)
        order_fingerprint = self._order_fingerprint(stations)
        now_us = to_us(self.now())

        with self.db.write() as conn:
            previous = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            if previous is not None:
                if previous["fingerprint"] != order_fingerprint:
                    raise ApiError(
                        409,
                        "work_order_conflict",
                        "work_order_id was already submitted with a different station set",
                    )
                return {
                    "replayed": True,
                    **self._order_json_locked(conn, previous),
                }

            # All stations must already exist; re-checked under the write lock.
            for sid in stations:
                found = conn.execute(
                    "SELECT station_id FROM stations WHERE station_id = ?", (sid,)
                ).fetchone()
                if found is None:
                    raise ApiError(404, "unknown_station", f"station {sid!r} not found")

            conn.execute(
                "INSERT INTO work_orders (work_order_id, stations_json, fingerprint,"
                " description, status, submitted_us) VALUES (?, ?, ?, ?, ?, ?)",
                (
                    work_order_id,
                    json.dumps(stations),
                    order_fingerprint,
                    description,
                    ORDER_WAITING,
                    now_us,
                ),
            )
            for position, sid in enumerate(stations):
                conn.execute(
                    "INSERT INTO work_order_stations (work_order_id, station_id, position,"
                    " returned_us) VALUES (?, ?, ?, NULL)",
                    (work_order_id, sid, position),
                )
            row = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            return {"replayed": False, **self._order_json_locked(conn, row)}

    def start_work_order(self, work_order_id: str) -> dict:
        now_us = to_us(self.now())
        with self.db.write() as conn:
            self._mark_missed_locked(conn, now_us)
            row = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            if row is None:
                raise ApiError(404, "unknown_work_order", f"work order {work_order_id!r} not found")
            if row["status"] == ORDER_STARTED:
                # Starting is idempotent while the order is in maintenance; no
                # partial stations are ever granted, so a retry is harmless.
                return {"started": True, **self._order_json_locked(conn, row)}
            if row["status"] == ORDER_COMPLETED:
                return {"started": True, **self._order_json_locked(conn, row)}
            if row["status"] == ORDER_CANCELLED:
                raise ApiError(
                    409, "work_order_cancelled", "work order was cancelled"
                )

            blockers = self._order_blockers_locked(conn, row, now_us)
            if blockers:
                return {
                    "started": False,
                    "work_order_id": work_order_id,
                    "status": ORDER_WAITING,
                    "blockers": blockers,
                }

            conn.execute(
                "UPDATE work_orders SET status = ?, started_us = ?,"
                " start_requested_us = COALESCE(start_requested_us, ?)"
                " WHERE work_order_id = ?",
                (ORDER_STARTED, now_us, now_us, work_order_id),
            )
            row = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            return {"started": True, **self._order_json_locked(conn, row)}

    def cancel_work_order(self, work_order_id: str) -> dict:
        now_us = to_us(self.now())
        with self.db.write() as conn:
            row = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            if row is None:
                raise ApiError(404, "unknown_work_order", f"work order {work_order_id!r} not found")
            if row["status"] == ORDER_CANCELLED:
                return self._order_json_locked(conn, row)
            if row["status"] == ORDER_STARTED:
                raise ApiError(
                    409,
                    "work_order_started",
                    "a started work order is closed by handing stations back, not cancelled",
                )
            if row["status"] == ORDER_COMPLETED:
                raise ApiError(409, "work_order_completed", "work order is already completed")
            conn.execute(
                "UPDATE work_orders SET status = ?, cancelled_us = ? WHERE work_order_id = ?",
                (ORDER_CANCELLED, now_us, work_order_id),
            )
            # Withdrawing the order releases every stock reservation it still
            # holds; used ones stay booked as installations.
            conn.execute(
                "UPDATE part_reservations SET state = ?, closed_us = ?"
                " WHERE work_order_id = ? AND state = ?",
                (RESERVATION_RELEASED, now_us, work_order_id, RESERVATION_ACTIVE),
            )
            row = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            result = self._order_json_locked(conn, row)
            result["cancelled"] = True
            return result

    def get_work_order(self, work_order_id: str) -> dict:
        with self.db.read() as conn:
            row = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            if row is None:
                raise ApiError(404, "unknown_work_order", f"work order {work_order_id!r} not found")
            return self._order_json_locked(conn, row)

    def list_work_orders(self, station_id: Optional[str] = None) -> list[dict]:
        with self.db.read() as conn:
            if station_id is None:
                rows = conn.execute(
                    "SELECT * FROM work_orders ORDER BY order_seq"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT w.* FROM work_orders w JOIN work_order_stations s"
                    " ON s.work_order_id = w.work_order_id"
                    " WHERE s.station_id = ? ORDER BY w.order_seq",
                    (station_id,),
                ).fetchall()
            return [self._order_json_locked(conn, r) for r in rows]

    def _require_started_station_locked(self, conn, work_order_id: str, station_id: str):
        order = conn.execute(
            "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
        ).fetchone()
        if order is None:
            raise ApiError(404, "unknown_work_order", f"work order {work_order_id!r} not found")
        station = conn.execute(
            "SELECT * FROM work_order_stations WHERE work_order_id = ? AND station_id = ?",
            (work_order_id, station_id),
        ).fetchone()
        if station is None:
            raise ApiError(
                404,
                "station_not_in_order",
                f"station {station_id!r} is not part of work order {work_order_id!r}",
            )
        return order, station

    def start_round(
        self, work_order_id: str, station_id: str, round_id: Optional[str] = None
    ) -> dict:
        """Start a trial-run round.  Any currently undecided round is superseded,
        so its not-yet-accepted reports are rejected from then on."""

        if not round_id:
            round_id = f"round-{secrets.token_hex(6)}"
        if not round_id:
            raise ApiError(400, "missing_round_id", "round_id must not be empty")
        now_us = to_us(self.now())
        with self.db.write() as conn:
            order, station = self._require_started_station_locked(
                conn, work_order_id, station_id
            )
            if order["status"] == ORDER_CANCELLED:
                raise ApiError(409, "work_order_cancelled", "work order was cancelled")
            if order["status"] == ORDER_WAITING:
                raise ApiError(
                    409, "work_order_not_started", "work order has not started yet"
                )
            # A handed-back station refuses further reports whether the order is
            # still in maintenance for its siblings or already completed.
            if station["returned_us"] is not None:
                raise ApiError(
                    409, "station_returned", "station has already been handed back"
                )
            existing = conn.execute(
                "SELECT * FROM work_order_rounds WHERE work_order_id = ? AND station_id = ?"
                " AND round_id = ?",
                (work_order_id, station_id, round_id),
            ).fetchone()
            if existing is not None:
                # Retry with the same round identifier: return the same round.
                return {
                    "replayed": True,
                    **self._round_json(existing),
                    **self._station_round_view_locked(conn, work_order_id, station_id),
                }
            # A station under parts logistics may trial only once every planned
            # position is installed and no recalled part sits in place.
            self._require_trial_ready_locked(conn, work_order_id, station_id)
            conn.execute(
                "UPDATE work_order_rounds SET state = ?, decided_us = ?"
                " WHERE work_order_id = ? AND station_id = ? AND state = ?",
                (ROUND_SUPERSEDED, now_us, work_order_id, station_id, ROUND_ACTIVE),
            )
            round_no = int(
                conn.execute(
                    "SELECT COALESCE(MAX(round_no), 0) AS n FROM work_order_rounds"
                    " WHERE work_order_id = ? AND station_id = ?",
                    (work_order_id, station_id),
                ).fetchone()["n"]
            ) + 1
            conn.execute(
                "INSERT INTO work_order_rounds (work_order_id, station_id, round_no,"
                " round_id, state, started_us) VALUES (?, ?, ?, ?, ?, ?)",
                (work_order_id, station_id, round_no, round_id, ROUND_ACTIVE, now_us),
            )
            row = conn.execute(
                "SELECT * FROM work_order_rounds WHERE work_order_id = ? AND station_id = ?"
                " AND round_id = ?",
                (work_order_id, station_id, round_id),
            ).fetchone()
            response = {"replayed": False, **self._round_json(row)}
            response.update(self._station_round_view_locked(conn, work_order_id, station_id))
            return response

    def _station_round_view_locked(self, conn, work_order_id: str, station_id: str) -> dict:
        station = conn.execute(
            "SELECT * FROM work_order_stations WHERE work_order_id = ? AND station_id = ?",
            (work_order_id, station_id),
        ).fetchone()
        return {
            "work_order_id": work_order_id,
            "station_id": station_id,
            "returned": station["returned_us"] is not None,
            "returned_at": iso_utc(from_us(station["returned_us"]))
            if station["returned_us"]
            else None,
        }

    def _require_trial_ready_locked(self, conn, work_order_id: str, station_id: str) -> None:
        """Gate a new trial round for a station.

        Every position planned under this order must be installed, and no
        recalled-batch part may still sit in place at the station.  Stations
        with no plan and no recalled assembly pass trivially, which keeps the
        original behaviour for stations outside parts logistics.
        """

        uninstalled = self._uninstalled_positions_locked(conn, work_order_id, station_id)
        if uninstalled:
            raise ApiError(
                409,
                "parts_not_installed",
                "planned positions are not installed yet: " + ", ".join(uninstalled),
                positions=uninstalled,
            )
        recalled = self._recalled_in_place_locked(conn, station_id)
        if recalled:
            raise ApiError(
                409,
                "recalled_part_installed",
                "recalled parts are still in place at this station; replace them first",
                recalled_parts=recalled,
            )

    def _invalidate_rounds_locked(
        self,
        conn,
        now_us: int,
        *,
        station_id: str,
        work_order_id: Optional[str] = None,
    ) -> int:
        """Kill the undecided trial rounds hit by a swap, plan change or recall.

        An invalidated round keeps its row and its accepted reports (they
        still replay), but accepts no new result; the crew starts a fresh
        round.  At most one started order can hold a station at a time, so a
        station-wide invalidation only ever hits the holding order's rounds.
        """

        if work_order_id is None:
            cur = conn.execute(
                "UPDATE work_order_rounds SET state = ?, decided_us = ?"
                " WHERE station_id = ? AND state = ?",
                (ROUND_INVALIDATED, now_us, station_id, ROUND_ACTIVE),
            )
        else:
            cur = conn.execute(
                "UPDATE work_order_rounds SET state = ?, decided_us = ?"
                " WHERE work_order_id = ? AND station_id = ? AND state = ?",
                (ROUND_INVALIDATED, now_us, work_order_id, station_id, ROUND_ACTIVE),
            )
        return cur.rowcount

    def _station_needs_explicit_round_locked(
        self, conn, work_order_id: str, station_id: str
    ) -> bool:
        """Stations with assembly history or provisioning must start rounds
        explicitly; the rest keep the original report-opens-a-round shortcut."""

        if (
            conn.execute(
                "SELECT 1 FROM installations WHERE station_id = ? LIMIT 1", (station_id,)
            ).fetchone()
            is not None
        ):
            return True
        return (
            conn.execute(
                "SELECT 1 FROM work_order_parts WHERE work_order_id = ? AND station_id = ?"
                " LIMIT 1",
                (work_order_id, station_id),
            ).fetchone()
            is not None
        )

    def report_trial(
        self,
        work_order_id: str,
        station_id: str,
        round_id: str,
        report_id: str,
        outcome: str,
        result: Any = None,
    ) -> dict:
        if not report_id:
            raise ApiError(400, "missing_report_id", "report_id is required")
        if outcome not in TRIAL_OUTCOMES:
            raise ApiError(
                400,
                "invalid_outcome",
                f"outcome must be one of {', '.join(TRIAL_OUTCOMES)}",
            )
        report_fingerprint = fingerprint(
            {
                "work_order_id": work_order_id,
                "station_id": station_id,
                "round_id": round_id,
                "outcome": outcome,
                "result": result,
            }
        )
        now_us = to_us(self.now())
        with self.db.write() as conn:
            previous = conn.execute(
                "SELECT * FROM work_order_reports WHERE report_id = ?", (report_id,)
            ).fetchone()
            if previous is not None:
                if previous["fingerprint"] != report_fingerprint:
                    raise ApiError(
                        409,
                        "report_id_conflict",
                        "report_id was already accepted with different content",
                    )
                return {"replayed": True, **json.loads(previous["response_json"])}

            order, station = self._require_started_station_locked(
                conn, work_order_id, station_id
            )
            if order["status"] == ORDER_CANCELLED:
                raise ApiError(409, "work_order_cancelled", "work order was cancelled")
            if order["status"] == ORDER_WAITING:
                raise ApiError(
                    409, "work_order_not_started", "work order has not started yet"
                )
            if station["returned_us"] is not None:
                raise ApiError(
                    409, "station_returned", "station has already been handed back"
                )
            rnd = conn.execute(
                "SELECT * FROM work_order_rounds WHERE work_order_id = ? AND station_id = ?"
                " AND round_id = ?",
                (work_order_id, station_id, round_id),
            ).fetchone()
            if rnd is not None and rnd["state"] == ROUND_INVALIDATED:
                # The station's assembly, this order's plan or an in-place
                # batch's recall state changed after the round started.
                raise ApiError(
                    409,
                    "round_invalidated",
                    "this trial round was invalidated by a swap, a provisioning"
                    " change or a recall; start a new round",
                )
            if rnd is not None and rnd["state"] != ROUND_ACTIVE:
                # This round already accepted its one result, or a newer round
                # superseded it.  Its outstanding reports are dead.
                raise ApiError(
                    409,
                    "round_superseded",
                    "this trial round is no longer current (decided or superseded);"
                    " start a new round",
                )
            if rnd is None:
                if self._station_needs_explicit_round_locked(
                    conn, work_order_id, station_id
                ):
                    raise ApiError(
                        409,
                        "round_start_required",
                        "this station has assembly records or provisioning under"
                        " this work order; start a trial round explicitly first",
                    )
                # A report under a fresh round identifier opens that round and
                # supersedes the previous undecided one: reports still pending
                # against the old round stop being admissible.
                conn.execute(
                    "UPDATE work_order_rounds SET state = ?, decided_us = ?"
                    " WHERE work_order_id = ? AND station_id = ? AND state = ?",
                    (ROUND_SUPERSEDED, now_us, work_order_id, station_id, ROUND_ACTIVE),
                )
                round_no = int(
                    conn.execute(
                        "SELECT COALESCE(MAX(round_no), 0) AS n FROM work_order_rounds"
                        " WHERE work_order_id = ? AND station_id = ?",
                        (work_order_id, station_id),
                    ).fetchone()["n"]
                ) + 1
                conn.execute(
                    "INSERT INTO work_order_rounds (work_order_id, station_id, round_no,"
                    " round_id, state, started_us) VALUES (?, ?, ?, ?, ?, ?)",
                    (work_order_id, station_id, round_no, round_id, ROUND_ACTIVE, now_us),
                )
                rnd = conn.execute(
                    "SELECT * FROM work_order_rounds WHERE work_order_id = ?"
                    " AND station_id = ? AND round_id = ?",
                    (work_order_id, station_id, round_id),
                ).fetchone()

            encoded = json.dumps(result, sort_keys=True) if result is not None else None
            if outcome == TRIAL_QUALIFIED:
                conn.execute(
                    "UPDATE work_order_rounds SET state = ?, decided_us = ?,"
                    " accepted_report_id = ? WHERE work_order_id = ? AND station_id = ?"
                    " AND round_id = ?",
                    (ROUND_QUALIFIED, now_us, report_id, work_order_id, station_id, round_id),
                )
                conn.execute(
                    "UPDATE work_order_stations SET returned_us = ?"
                    " WHERE work_order_id = ? AND station_id = ? AND returned_us IS NULL",
                    (now_us, work_order_id, station_id),
                )
                # Hand-back ends the station's part of the order: any stock
                # reservation still unused is released (defensively; the trial
                # gate already required every planned position installed).
                conn.execute(
                    "UPDATE part_reservations SET state = ?, closed_us = ?"
                    " WHERE work_order_id = ? AND station_id = ? AND state = ?",
                    (RESERVATION_RELEASED, now_us, work_order_id, station_id,
                     RESERVATION_ACTIVE),
                )
                self._maybe_complete_order_locked(conn, work_order_id, now_us)
                station_state = "returned"
            else:
                conn.execute(
                    "UPDATE work_order_rounds SET state = ?, decided_us = ?,"
                    " accepted_report_id = ? WHERE work_order_id = ? AND station_id = ?"
                    " AND round_id = ?",
                    (ROUND_FAILED, now_us, report_id, work_order_id, station_id, round_id),
                )
                station_state = "failed_awaiting_new_round"

            refreshed_station = conn.execute(
                "SELECT * FROM work_order_stations WHERE work_order_id = ? AND station_id = ?",
                (work_order_id, station_id),
            ).fetchone()
            refreshed_order = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            response = {
                "work_order_id": work_order_id,
                "station_id": station_id,
                "round_id": round_id,
                "round_no": rnd["round_no"],
                "report_id": report_id,
                "outcome": outcome,
                "result": result,
                "accepted_at": iso_utc(from_us(now_us)),
                "station_state": station_state,
                "returned": refreshed_station["returned_us"] is not None,
                "returned_at": iso_utc(from_us(refreshed_station["returned_us"]))
                if refreshed_station["returned_us"]
                else None,
                "work_order_status": refreshed_order["status"],
                "completed_at": iso_utc(from_us(refreshed_order["completed_us"]))
                if refreshed_order["completed_us"]
                else None,
            }
            conn.execute(
                "INSERT INTO work_order_reports (report_id, fingerprint, work_order_id,"
                " station_id, round_id, round_no, outcome, result_json, response_json,"
                " accepted_us) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    report_id,
                    report_fingerprint,
                    work_order_id,
                    station_id,
                    round_id,
                    rnd["round_no"],
                    outcome,
                    encoded,
                    json.dumps(response, sort_keys=True),
                    now_us,
                ),
            )
            self._enqueue_delivery_locked(
                conn,
                station_id=station_id,
                category=DELIVERY_TRIAL,
                report_id=report_id,
                adopted_us=now_us,
                payload={
                    "category": DELIVERY_TRIAL,
                    "station_id": station_id,
                    "work_order_id": work_order_id,
                    "round_id": round_id,
                    "round_no": rnd["round_no"],
                    "report_id": report_id,
                    "outcome": outcome,
                    "accepted_at": response["accepted_at"],
                    "result": result,
                },
            )
            return {"replayed": False, **response}

    def _maybe_complete_order_locked(self, conn, work_order_id: str, now_us: int) -> None:
        remaining = conn.execute(
            "SELECT COUNT(*) AS n FROM work_order_stations"
            " WHERE work_order_id = ? AND returned_us IS NULL",
            (work_order_id,),
        ).fetchone()["n"]
        if remaining == 0:
            conn.execute(
                "UPDATE work_orders SET status = ?, completed_us = ?"
                " WHERE work_order_id = ? AND status = ?",
                (ORDER_COMPLETED, now_us, work_order_id, ORDER_STARTED),
            )

    def list_trial_reports(self, work_order_id: str, station_id: Optional[str] = None) -> list[dict]:
        self.get_work_order(work_order_id)
        sql = "SELECT * FROM work_order_reports WHERE work_order_id = ?"
        args: list[Any] = [work_order_id]
        if station_id is not None:
            sql += " AND station_id = ?"
            args.append(station_id)
        sql += " ORDER BY accepted_us, report_id"
        with self.db.read() as conn:
            rows = conn.execute(sql, args).fetchall()
        return [
            {
                "report_id": r["report_id"],
                "station_id": r["station_id"],
                "round_id": r["round_id"],
                "round_no": r["round_no"],
                "outcome": r["outcome"],
                "result": json.loads(r["result_json"]) if r["result_json"] else None,
                "accepted_at": iso_utc(from_us(r["accepted_us"])),
            }
            for r in rows
        ]

    # ------------------------------------------------------------------
    # Sensor registry and batches
    # ------------------------------------------------------------------
    #
    # A serial is registered to exactly one batch; re-registering the same
    # serial with the same batch replays, with another batch conflicts.  Units
    # of a recalled batch arriving later are quarantined on arrival.

    def _require_batch_locked(self, conn, batch_id: str, now_us: int):
        row = conn.execute(
            "SELECT * FROM batches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO batches (batch_id, first_seen_us) VALUES (?, ?)",
                (batch_id, now_us),
            )
            row = conn.execute(
                "SELECT * FROM batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
        return row

    def _sensor_json_locked(self, conn, row) -> dict:
        batch = conn.execute(
            "SELECT * FROM batches WHERE batch_id = ?", (row["batch_id"],)
        ).fetchone()
        placement = None
        if row["status"] == SENSOR_INSTALLED:
            slot = conn.execute(
                "SELECT station_id, position FROM assembly WHERE serial = ?",
                (row["serial"],),
            ).fetchone()
            if slot is not None:
                placement = {
                    "station_id": slot["station_id"],
                    "position": slot["position"],
                }
        return {
            "serial": row["serial"],
            "batch_id": row["batch_id"],
            "status": row["status"],
            "batch_recalled": batch is not None and batch["recalled_us"] is not None,
            "registered_at": iso_utc(from_us(row["registered_us"])),
            "placement": placement,
        }

    def register_sensor(self, serial: str, batch_id: str) -> dict:
        if not serial:
            raise ApiError(400, "missing_serial", "serial is required")
        if not batch_id:
            raise ApiError(400, "missing_batch_id", "batch_id is required")
        now_us = to_us(self.now())
        with self.db.write() as conn:
            row = conn.execute(
                "SELECT * FROM sensors WHERE serial = ?", (serial,)
            ).fetchone()
            if row is not None:
                if row["batch_id"] != batch_id:
                    raise ApiError(
                        409,
                        "serial_batch_conflict",
                        f"serial {serial!r} is already registered to batch"
                        f" {row['batch_id']!r}",
                    )
                return {"replayed": True, **self._sensor_json_locked(conn, row)}
            batch = self._require_batch_locked(conn, batch_id, now_us)
            status = (
                SENSOR_QUARANTINED
                if batch["recalled_us"] is not None
                else SENSOR_IN_STOCK
            )
            conn.execute(
                "INSERT INTO sensors (serial, batch_id, status, registered_us)"
                " VALUES (?, ?, ?, ?)",
                (serial, batch_id, status, now_us),
            )
            row = conn.execute(
                "SELECT * FROM sensors WHERE serial = ?", (serial,)
            ).fetchone()
            return {"replayed": False, **self._sensor_json_locked(conn, row)}

    def get_sensor(self, serial: str) -> dict:
        with self.db.read() as conn:
            row = conn.execute(
                "SELECT * FROM sensors WHERE serial = ?", (serial,)
            ).fetchone()
            if row is None:
                raise ApiError(404, "unknown_serial", f"sensor {serial!r} not found")
            return self._sensor_json_locked(conn, row)

    def list_sensors(
        self, batch_id: Optional[str] = None, status: Optional[str] = None
    ) -> list[dict]:
        if status is not None and status not in SENSOR_STATUSES:
            raise ApiError(
                400, "invalid_status", f"status must be one of {', '.join(SENSOR_STATUSES)}"
            )
        sql = "SELECT * FROM sensors"
        args: list[Any] = []
        clauses = []
        if batch_id is not None:
            clauses.append("batch_id = ?")
            args.append(batch_id)
        if status is not None:
            clauses.append("status = ?")
            args.append(status)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY batch_id, serial"
        with self.db.read() as conn:
            rows = conn.execute(sql, args).fetchall()
            return [self._sensor_json_locked(conn, r) for r in rows]

    def list_batches(self) -> list[dict]:
        with self.db.read() as conn:
            rows = conn.execute("SELECT * FROM batches ORDER BY batch_id").fetchall()
            result = []
            for b in rows:
                counts = {s: 0 for s in SENSOR_STATUSES}
                for r in conn.execute(
                    "SELECT status, COUNT(*) AS n FROM sensors WHERE batch_id = ?"
                    " GROUP BY status",
                    (b["batch_id"],),
                ).fetchall():
                    counts[r["status"]] = r["n"]
                reserved = conn.execute(
                    "SELECT COUNT(*) AS n FROM part_reservations"
                    " WHERE batch_id = ? AND state = ?",
                    (b["batch_id"], RESERVATION_ACTIVE),
                ).fetchone()["n"]
                result.append(
                    {
                        "batch_id": b["batch_id"],
                        "recalled": b["recalled_us"] is not None,
                        "recalled_at": iso_utc(from_us(b["recalled_us"]))
                        if b["recalled_us"]
                        else None,
                        "recall_reason": b["recall_reason"],
                        "in_stock": counts[SENSOR_IN_STOCK],
                        "installed": counts[SENSOR_INSTALLED],
                        "quarantined": counts[SENSOR_QUARANTINED],
                        "active_reservations": reserved,
                    }
                )
            return result

    # ------------------------------------------------------------------
    # Provisioning (备料): plan positions and reserve stock quota
    # ------------------------------------------------------------------
    #
    # One application lists (station, position, batch) items for a work order.
    # Every *new* or *batch-changed* requirement takes one unit of in-stock
    # quota of its batch; the whole application is validated first, so either
    # every listed position is satisfied or the previous plan and reservations
    # stand untouched.  Re-requesting the current batch of a position whose
    # reservation is still active is a no-op; re-requesting it after the
    # reservation was consumed re-provisions the position (a new requirement).

    def _parts_view_locked(
        self, conn, work_order_id: str, station_id: Optional[str] = None
    ) -> list[dict]:
        sql = "SELECT * FROM work_order_parts WHERE work_order_id = ?"
        args: list[Any] = [work_order_id]
        if station_id is not None:
            sql += " AND station_id = ?"
            args.append(station_id)
        sql += " ORDER BY station_id, position"
        return [
            self._part_json_locked(conn, row)
            for row in conn.execute(sql, args).fetchall()
        ]

    def _part_json_locked(self, conn, part) -> dict:
        reservations = conn.execute(
            "SELECT * FROM part_reservations WHERE work_order_id = ? AND station_id = ?"
            " AND position = ? ORDER BY reservation_id",
            (part["work_order_id"], part["station_id"], part["position"]),
        ).fetchall()
        latest = reservations[-1] if reservations else None
        if latest is not None and latest["state"] == RESERVATION_ACTIVE:
            state = "provisioned"
        elif latest is not None and latest["state"] == RESERVATION_USED:
            state = "installed"
        else:
            state = "awaiting_provisioning"
        installed = None
        if latest is not None and latest["state"] == RESERVATION_USED:
            inst = conn.execute(
                "SELECT * FROM installations WHERE reservation_id = ?",
                (latest["reservation_id"],),
            ).fetchone()
            if inst is not None:
                installed = {
                    "serial": inst["new_serial"],
                    "installed_at": iso_utc(from_us(inst["installed_us"])),
                    "request_id": inst["request_id"],
                }
        batch = conn.execute(
            "SELECT recalled_us FROM batches WHERE batch_id = ?", (part["batch_id"],)
        ).fetchone()
        return {
            "work_order_id": part["work_order_id"],
            "station_id": part["station_id"],
            "position": part["position"],
            "batch_id": part["batch_id"],
            "batch_recalled": batch is not None and batch["recalled_us"] is not None,
            "state": state,
            "installed": installed,
            "reservations": [
                {
                    "reservation_id": r["reservation_id"],
                    "batch_id": r["batch_id"],
                    "state": r["state"],
                    "request_id": r["request_id"],
                    "created_at": iso_utc(from_us(r["created_us"])),
                    "closed_at": iso_utc(from_us(r["closed_us"]))
                    if r["closed_us"]
                    else None,
                }
                for r in reservations
            ],
        }

    def list_work_order_parts(
        self, work_order_id: str, station_id: Optional[str] = None
    ) -> list[dict]:
        self.get_work_order(work_order_id)
        with self.db.read() as conn:
            return self._parts_view_locked(conn, work_order_id, station_id)

    def provision_parts(
        self, work_order_id: str, request_id: str, items: list[dict[str, Any]]
    ) -> dict:
        if not request_id:
            raise ApiError(400, "missing_request_id", "request_id is required")
        if not items:
            raise ApiError(400, "missing_items", "at least one item is required")
        normalized: list[dict[str, str]] = []
        seen: set[tuple[str, str]] = set()
        for item in items:
            station_id = str(item.get("station_id") or "")
            position = str(item.get("position") or "")
            batch_id = str(item.get("batch_id") or "")
            if not station_id or not position or not batch_id:
                raise ApiError(
                    400,
                    "invalid_item",
                    "each item needs a non-empty station_id, position and batch_id",
                )
            key = (station_id, position)
            if key in seen:
                raise ApiError(
                    400,
                    "duplicate_position",
                    f"position {position!r} on station {station_id!r} is listed twice",
                )
            seen.add(key)
            normalized.append(
                {"station_id": station_id, "position": position, "batch_id": batch_id}
            )
        normalized.sort(key=lambda i: (i["station_id"], i["position"]))
        request_fingerprint = fingerprint(
            {"work_order_id": work_order_id, "items": normalized}
        )
        now_us = to_us(self.now())

        with self.db.write() as conn:
            previous = conn.execute(
                "SELECT * FROM part_requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            if previous is not None:
                if previous["fingerprint"] != request_fingerprint:
                    raise ApiError(
                        409,
                        "request_id_conflict",
                        "request_id was already used with different request content",
                    )
                return {"replayed": True, **json.loads(previous["response_json"])}

            order = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            if order is None:
                raise ApiError(
                    404, "unknown_work_order", f"work order {work_order_id!r} not found"
                )
            if order["status"] == ORDER_CANCELLED:
                raise ApiError(409, "work_order_cancelled", "work order was cancelled")
            if order["status"] == ORDER_COMPLETED:
                raise ApiError(
                    409, "work_order_completed", "work order is already completed"
                )
            # Provisioning is open to every station of the order that has not
            # been handed back, before or after the group start.
            for item in normalized:
                srow = conn.execute(
                    "SELECT * FROM work_order_stations WHERE work_order_id = ?"
                    " AND station_id = ?",
                    (work_order_id, item["station_id"]),
                ).fetchone()
                if srow is None:
                    raise ApiError(
                        404,
                        "station_not_in_order",
                        f"station {item['station_id']!r} is not part of work order"
                        f" {work_order_id!r}",
                    )
                if srow["returned_us"] is not None:
                    raise ApiError(
                        409,
                        "station_returned",
                        f"station {item['station_id']!r} has already been handed back",
                    )

            # Plan the changes without applying them; the whole application is
            # validated against stock before anything moves.
            applied: list[dict[str, Any]] = []
            takes: dict[str, int] = {}
            releases: dict[str, int] = {}
            for item in normalized:
                plan = conn.execute(
                    "SELECT * FROM work_order_parts WHERE work_order_id = ?"
                    " AND station_id = ? AND position = ?",
                    (work_order_id, item["station_id"], item["position"]),
                ).fetchone()
                active = conn.execute(
                    "SELECT * FROM part_reservations WHERE work_order_id = ?"
                    " AND station_id = ? AND position = ? AND state = ?",
                    (
                        work_order_id,
                        item["station_id"],
                        item["position"],
                        RESERVATION_ACTIVE,
                    ),
                ).fetchone()
                old_batch = plan["batch_id"] if plan is not None else None
                change: Optional[str] = None
                release_id: Optional[int] = None
                if plan is None:
                    change = "created"
                elif old_batch != item["batch_id"]:
                    change = "batch_changed"
                    if active is not None:
                        release_id = active["reservation_id"]
                        releases[old_batch] = releases.get(old_batch, 0) + 1
                elif active is None:
                    # Same batch, but the previous reservation was consumed
                    # (or lapsed): a fresh requirement for the same position.
                    change = "reprovisioned"
                if change is None:
                    applied.append(
                        {
                            **item,
                            "change": "unchanged",
                            "old_batch_id": old_batch,
                            "reservation_id": active["reservation_id"],
                        }
                    )
                    continue
                takes[item["batch_id"]] = takes.get(item["batch_id"], 0) + 1
                applied.append(
                    {
                        **item,
                        "change": change,
                        "old_batch_id": old_batch,
                        "reservation_id": None,
                        "_release": release_id,
                    }
                )

            # Stock check per batch: usable in-stock units minus the quota
            # already reserved.  Net changes (a swap of two batches between
            # two positions) only need the difference.
            shortages = []
            for batch_id, count in sorted(takes.items()):
                net = count - releases.get(batch_id, 0)
                if net <= 0:
                    continue
                usable = conn.execute(
                    "SELECT COUNT(*) AS n FROM sensors WHERE batch_id = ? AND status = ?",
                    (batch_id, SENSOR_IN_STOCK),
                ).fetchone()["n"]
                reserved = conn.execute(
                    "SELECT COUNT(*) AS n FROM part_reservations"
                    " WHERE batch_id = ? AND state = ?",
                    (batch_id, RESERVATION_ACTIVE),
                ).fetchone()["n"]
                available = usable - reserved
                if available < net:
                    shortages.append(
                        {
                            "batch_id": batch_id,
                            "available": max(available, 0),
                            "required": net,
                        }
                    )
            if shortages:
                raise ApiError(
                    409,
                    "insufficient_stock",
                    "not enough usable in-stock sensors to satisfy the application;"
                    " the previous plan and reservations stand unchanged",
                    shortages=shortages,
                )

            for entry in applied:
                if entry["change"] == "unchanged":
                    continue
                if entry["_release"] is not None:
                    conn.execute(
                        "UPDATE part_reservations SET state = ?, closed_us = ?"
                        " WHERE reservation_id = ?",
                        (RESERVATION_RELEASED, now_us, entry["_release"]),
                    )
                cur = conn.execute(
                    "INSERT INTO part_reservations (work_order_id, station_id, position,"
                    " batch_id, state, request_id, created_us)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        work_order_id,
                        entry["station_id"],
                        entry["position"],
                        entry["batch_id"],
                        RESERVATION_ACTIVE,
                        request_id,
                        now_us,
                    ),
                )
                entry["reservation_id"] = int(cur.lastrowid)
                conn.execute(
                    "INSERT INTO work_order_parts (work_order_id, station_id, position,"
                    " batch_id, created_us, updated_us) VALUES (?, ?, ?, ?, ?, ?)"
                    " ON CONFLICT (work_order_id, station_id, position)"
                    " DO UPDATE SET batch_id = excluded.batch_id,"
                    " updated_us = excluded.updated_us",
                    (
                        work_order_id,
                        entry["station_id"],
                        entry["position"],
                        entry["batch_id"],
                        now_us,
                        now_us,
                    ),
                )
                # Changing this order's plan kills the station's undecided
                # trial rounds for this order.
                self._invalidate_rounds_locked(
                    conn, now_us, station_id=entry["station_id"], work_order_id=work_order_id
                )
            for entry in applied:
                entry.pop("_release", None)

            response = {
                "request_id": request_id,
                "work_order_id": work_order_id,
                "applied": applied,
                "parts": self._parts_view_locked(conn, work_order_id),
            }
            conn.execute(
                "INSERT INTO part_requests (request_id, fingerprint, work_order_id,"
                " response_json, created_us) VALUES (?, ?, ?, ?, ?)",
                (
                    request_id,
                    request_fingerprint,
                    work_order_id,
                    json.dumps(response, sort_keys=True),
                    now_us,
                ),
            )
            return {"replayed": False, **response}

    # ------------------------------------------------------------------
    # Installation (换装): swap a physical unit against a reservation
    # ------------------------------------------------------------------

    def _installation_json(self, row) -> dict:
        return {
            "install_seq": row["install_seq"],
            "request_id": row["request_id"],
            "work_order_id": row["work_order_id"],
            "station_id": row["station_id"],
            "position": row["position"],
            "batch_id": row["batch_id"],
            "old_serial": row["old_serial"],
            "new_serial": row["new_serial"],
            "installed_at": iso_utc(from_us(row["installed_us"])),
        }

    def install_part(
        self,
        work_order_id: str,
        request_id: str,
        station_id: str,
        position: str,
        serial: str,
    ) -> dict:
        if not request_id:
            raise ApiError(400, "missing_request_id", "request_id is required")
        if not position:
            raise ApiError(400, "missing_position", "position is required")
        if not serial:
            raise ApiError(400, "missing_serial", "serial is required")
        request_fingerprint = fingerprint(
            {
                "work_order_id": work_order_id,
                "station_id": station_id,
                "position": position,
                "serial": serial,
            }
        )
        now_us = to_us(self.now())

        with self.db.write() as conn:
            previous = conn.execute(
                "SELECT * FROM installations WHERE request_id = ?", (request_id,)
            ).fetchone()
            if previous is not None:
                if previous["fingerprint"] != request_fingerprint:
                    raise ApiError(
                        409,
                        "request_id_conflict",
                        "request_id was already used with different request content",
                    )
                return {"replayed": True, **json.loads(previous["response_json"])}

            order = conn.execute(
                "SELECT * FROM work_orders WHERE work_order_id = ?", (work_order_id,)
            ).fetchone()
            if order is None:
                raise ApiError(
                    404, "unknown_work_order", f"work order {work_order_id!r} not found"
                )
            if order["status"] == ORDER_CANCELLED:
                raise ApiError(409, "work_order_cancelled", "work order was cancelled")
            if order["status"] == ORDER_WAITING:
                raise ApiError(
                    409, "work_order_not_started", "work order has not started yet"
                )
            srow = conn.execute(
                "SELECT * FROM work_order_stations WHERE work_order_id = ?"
                " AND station_id = ?",
                (work_order_id, station_id),
            ).fetchone()
            if srow is None:
                raise ApiError(
                    404,
                    "station_not_in_order",
                    f"station {station_id!r} is not part of work order {work_order_id!r}",
                )
            if srow["returned_us"] is not None:
                raise ApiError(
                    409, "station_returned", "station has already been handed back"
                )
            plan = conn.execute(
                "SELECT * FROM work_order_parts WHERE work_order_id = ?"
                " AND station_id = ? AND position = ?",
                (work_order_id, station_id, position),
            ).fetchone()
            if plan is None:
                raise ApiError(
                    404,
                    "position_not_planned",
                    f"no provisioning plan for position {position!r} on station"
                    f" {station_id!r} in work order {work_order_id!r}",
                )
            reservation = conn.execute(
                "SELECT * FROM part_reservations WHERE work_order_id = ?"
                " AND station_id = ? AND position = ? AND state = ?",
                (work_order_id, station_id, position, RESERVATION_ACTIVE),
            ).fetchone()
            if reservation is None:
                raise ApiError(
                    409,
                    "position_not_provisioned",
                    "this position has no usable stock reservation (consumed or"
                    " lapsed); provision it again before installing",
                )
            sensor = conn.execute(
                "SELECT * FROM sensors WHERE serial = ?", (serial,)
            ).fetchone()
            if sensor is None:
                raise ApiError(404, "unknown_serial", f"sensor {serial!r} not found")
            if sensor["batch_id"] != plan["batch_id"]:
                raise ApiError(
                    409,
                    "batch_mismatch",
                    f"serial {serial!r} belongs to batch {sensor['batch_id']!r},"
                    f" but the plan requires batch {plan['batch_id']!r}",
                )
            if sensor["status"] == SENSOR_INSTALLED:
                raise ApiError(
                    409,
                    "serial_already_installed",
                    f"serial {serial!r} is already installed; one serial cannot"
                    " sit in two places",
                )
            if sensor["status"] == SENSOR_QUARANTINED:
                raise ApiError(
                    409,
                    "serial_quarantined",
                    f"serial {serial!r} is quarantined (recalled batch) and can"
                    " never be installed",
                )

            # Swap the physical unit: the old one returns to stock, or to
            # quarantine when its batch is recalled.
            old = conn.execute(
                "SELECT * FROM assembly WHERE station_id = ? AND position = ?",
                (station_id, position),
            ).fetchone()
            old_serial = None
            old_disposition = None
            if old is not None:
                old_serial = old["serial"]
                old_batch = conn.execute(
                    "SELECT * FROM batches WHERE batch_id = ?", (old["batch_id"],)
                ).fetchone()
                if old_batch is not None and old_batch["recalled_us"] is not None:
                    old_status = SENSOR_QUARANTINED
                    old_disposition = "quarantined"
                else:
                    old_status = SENSOR_IN_STOCK
                    old_disposition = "returned_to_stock"
                conn.execute(
                    "UPDATE sensors SET status = ? WHERE serial = ?",
                    (old_status, old_serial),
                )
                conn.execute(
                    "DELETE FROM assembly WHERE station_id = ? AND position = ?",
                    (station_id, position),
                )

            conn.execute(
                "UPDATE part_reservations SET state = ?, closed_us = ?"
                " WHERE reservation_id = ?",
                (RESERVATION_USED, now_us, reservation["reservation_id"]),
            )
            conn.execute(
                "UPDATE sensors SET status = ? WHERE serial = ?",
                (SENSOR_INSTALLED, serial),
            )
            # A swap at the station kills its undecided trial rounds.
            invalidated = self._invalidate_rounds_locked(
                conn, now_us, station_id=station_id
            )
            cur = conn.execute(
                "INSERT INTO installations (request_id, fingerprint, work_order_id,"
                " station_id, position, batch_id, reservation_id, old_serial,"
                " new_serial, installed_us, response_json)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '')",
                (
                    request_id,
                    request_fingerprint,
                    work_order_id,
                    station_id,
                    position,
                    plan["batch_id"],
                    reservation["reservation_id"],
                    old_serial,
                    serial,
                    now_us,
                ),
            )
            install_seq = int(cur.lastrowid)
            conn.execute(
                "INSERT INTO assembly (station_id, position, serial, batch_id,"
                " install_seq, installed_us) VALUES (?, ?, ?, ?, ?, ?)",
                (station_id, position, serial, plan["batch_id"], install_seq, now_us),
            )
            response = {
                "request_id": request_id,
                "install_seq": install_seq,
                "work_order_id": work_order_id,
                "station_id": station_id,
                "position": position,
                "batch_id": plan["batch_id"],
                "reservation_id": reservation["reservation_id"],
                "old_serial": old_serial,
                "new_serial": serial,
                "old_serial_disposition": old_disposition,
                "installed_at": iso_utc(from_us(now_us)),
                "invalidated_rounds": invalidated,
            }
            conn.execute(
                "UPDATE installations SET response_json = ? WHERE install_seq = ?",
                (json.dumps(response, sort_keys=True), install_seq),
            )
            return {"replayed": False, **response}

    # ------------------------------------------------------------------
    # Assembly views
    # ------------------------------------------------------------------

    def _assembly_json_locked(self, conn, row) -> dict:
        inst = conn.execute(
            "SELECT work_order_id, request_id FROM installations WHERE install_seq = ?",
            (row["install_seq"],),
        ).fetchone()
        batch = conn.execute(
            "SELECT recalled_us FROM batches WHERE batch_id = ?", (row["batch_id"],)
        ).fetchone()
        return {
            "station_id": row["station_id"],
            "position": row["position"],
            "serial": row["serial"],
            "batch_id": row["batch_id"],
            "batch_recalled": batch is not None and batch["recalled_us"] is not None,
            "installed_at": iso_utc(from_us(row["installed_us"])),
            "work_order_id": inst["work_order_id"] if inst else None,
            "request_id": inst["request_id"] if inst else None,
        }

    def get_assembly(self, station_id: str) -> dict:
        """The serial currently sitting in each position of the station."""

        self.get_station(station_id)
        with self.db.read() as conn:
            rows = conn.execute(
                "SELECT * FROM assembly WHERE station_id = ? ORDER BY position",
                (station_id,),
            ).fetchall()
            assembly = [self._assembly_json_locked(conn, r) for r in rows]
        return {
            "station_id": station_id,
            "assembly": assembly,
            "recalled_in_place": [e for e in assembly if e["batch_recalled"]],
        }

    def list_installations(self, station_id: str) -> list[dict]:
        """Every swap ever performed at the station, oldest first."""

        self.get_station(station_id)
        with self.db.read() as conn:
            rows = conn.execute(
                "SELECT * FROM installations WHERE station_id = ? ORDER BY install_seq",
                (station_id,),
            ).fetchall()
        return [self._installation_json(r) for r in rows]

    def list_work_order_installations(self, work_order_id: str) -> list[dict]:
        self.get_work_order(work_order_id)
        with self.db.read() as conn:
            rows = conn.execute(
                "SELECT * FROM installations WHERE work_order_id = ? ORDER BY install_seq",
                (work_order_id,),
            ).fetchall()
        return [self._installation_json(r) for r in rows]

    # ------------------------------------------------------------------
    # Batch recalls
    # ------------------------------------------------------------------
    #
    # A recall takes effect in one transaction: in-stock units of the batch
    # are quarantined (later arrivals are quarantined at registration), unused
    # reservations of the batch lapse (other batches keep theirs), and
    # installed units stay in place — they are listed by the impact query and
    # hold their station's routine dispatch until swapped out.

    def _recall_json_locked(self, conn, batch_id: str) -> dict:
        batch = conn.execute(
            "SELECT * FROM batches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        in_place = [
            self._assembly_json_locked(conn, row)
            for row in conn.execute(
                "SELECT * FROM assembly WHERE batch_id = ? ORDER BY station_id, position",
                (batch_id,),
            ).fetchall()
        ]
        return {
            "batch_id": batch_id,
            "recalled": batch["recalled_us"] is not None,
            "recalled_at": iso_utc(from_us(batch["recalled_us"]))
            if batch["recalled_us"]
            else None,
            "reason": batch["recall_reason"],
            "in_place": in_place,
        }

    def recall_batch(self, batch_id: str, reason: Optional[str] = None) -> dict:
        if not batch_id:
            raise ApiError(400, "missing_batch_id", "batch_id is required")
        now_us = to_us(self.now())
        with self.db.write() as conn:
            batch = self._require_batch_locked(conn, batch_id, now_us)
            if batch["recalled_us"] is not None:
                effects = (
                    json.loads(batch["recall_effects_json"])
                    if batch["recall_effects_json"]
                    else {}
                )
                return {"replayed": True, **self._recall_json_locked(conn, batch_id), **effects}

            conn.execute(
                "UPDATE batches SET recalled_us = ?, recall_reason = ? WHERE batch_id = ?",
                (now_us, reason, batch_id),
            )
            cur = conn.execute(
                "UPDATE sensors SET status = ? WHERE batch_id = ? AND status = ?",
                (SENSOR_QUARANTINED, batch_id, SENSOR_IN_STOCK),
            )
            quarantined = cur.rowcount
            cur = conn.execute(
                "UPDATE part_reservations SET state = ?, closed_us = ?"
                " WHERE batch_id = ? AND state = ?",
                (RESERVATION_LAPSED, now_us, batch_id, RESERVATION_ACTIVE),
            )
            lapsed = cur.rowcount
            # Installed units stay in place; their stations' undecided trial
            # rounds are invalidated because an in-place batch was recalled.
            stations = {
                row["station_id"]
                for row in conn.execute(
                    "SELECT station_id FROM assembly WHERE batch_id = ?", (batch_id,)
                ).fetchall()
            }
            invalidated = 0
            for sid in stations:
                invalidated += self._invalidate_rounds_locked(conn, now_us, station_id=sid)
            effects = {
                "quarantined_sensors": quarantined,
                "lapsed_reservations": lapsed,
                "invalidated_rounds": invalidated,
            }
            conn.execute(
                "UPDATE batches SET recall_effects_json = ? WHERE batch_id = ?",
                (json.dumps(effects, sort_keys=True), batch_id),
            )
            return {
                "replayed": False,
                **self._recall_json_locked(conn, batch_id),
                **effects,
            }

    def list_recalls(self) -> list[dict]:
        with self.db.read() as conn:
            rows = conn.execute(
                "SELECT * FROM batches WHERE recalled_us IS NOT NULL"
                " ORDER BY recalled_us, batch_id"
            ).fetchall()
        return [
            {
                "batch_id": r["batch_id"],
                "recalled_at": iso_utc(from_us(r["recalled_us"])),
                "reason": r["recall_reason"],
            }
            for r in rows
        ]

    def recall_impact(self, batch_id: str) -> dict:
        """Stations and positions still carrying the batch, however long ago
        the installing work order closed, plus current stock/reservation
        counts."""

        with self.db.read() as conn:
            batch = conn.execute(
                "SELECT * FROM batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if batch is None:
                raise ApiError(404, "unknown_batch", f"batch {batch_id!r} not found")
            impact = self._recall_json_locked(conn, batch_id)
            for entry in impact["in_place"]:
                if entry["work_order_id"] is not None:
                    order = conn.execute(
                        "SELECT status FROM work_orders WHERE work_order_id = ?",
                        (entry["work_order_id"],),
                    ).fetchone()
                    entry["work_order_status"] = order["status"] if order else None
                else:
                    entry["work_order_status"] = None
            counts = {s: 0 for s in SENSOR_STATUSES}
            for r in conn.execute(
                "SELECT status, COUNT(*) AS n FROM sensors WHERE batch_id = ?"
                " GROUP BY status",
                (batch_id,),
            ).fetchall():
                counts[r["status"]] = r["n"]
            impact["sensors"] = counts
            impact["active_reservations"] = conn.execute(
                "SELECT COUNT(*) AS n FROM part_reservations WHERE batch_id = ?"
                " AND state = ?",
                (batch_id, RESERVATION_ACTIVE),
            ).fetchone()["n"]
            return impact

    # ------------------------------------------------------------------
    # Report delivery to duty desks
    # ------------------------------------------------------------------
    #
    # Delivery is *enqueue-at-adoption*: the notification row is written in the
    # same BEGIN IMMEDIATE transaction that accepts the routine or trial
    # report, so once the report is in the ledger its delivery survives a
    # process exit.  Replayed reports never enqueue again (their previous
    # acceptance already did or did not, according to enablement at that time),
    # and reports accepted before delivery was enabled never enqueue later.
    #
    # Per station notifications are delivered strictly in adoption order (seq);
    # only the oldest unsigned one may be in flight.  Every assignment snapshot
    # carries (desk_epoch, assignment_seq).  A handover or desk change bumps
    # assignment_seq on the pending rows, so a response to a request issued
    # before the change can never sign them afterwards -- even when the desk
    # address is changed back to the same URL.

    def _enqueue_delivery_locked(
        self,
        conn,
        *,
        station_id: str,
        category: str,
        report_id: str,
        adopted_us: int,
        payload: dict[str, Any],
    ) -> None:
        config = conn.execute(
            "SELECT * FROM delivery_config WHERE station_id = ?", (station_id,)
        ).fetchone()
        if config is None or config["enabled_us"] is None:
            return
        if conn.execute(
            "SELECT 1 FROM delivery_notifications WHERE station_id = ?"
            " AND category = ? AND report_id = ?",
            (station_id, category, report_id),
        ).fetchone():
            return
        notification_id = f"deliv-{secrets.token_hex(12)}"
        conn.execute(
            "INSERT INTO delivery_notifications (notification_id, station_id, category,"
            " report_id, payload_json, adopted_us, desk_epoch, desk_id, desk_url,"
            " assignment_seq, assigned_us, status, attempts, next_retry_wall_us)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, 0, NULL)",
            (
                notification_id,
                station_id,
                category,
                report_id,
                json.dumps(payload, sort_keys=True, ensure_ascii=False),
                adopted_us,
                config["handover_seq"],
                config["desk_id"],
                config["desk_url"],
                adopted_us,
                DELIVERY_PENDING,
            ),
        )

    def _delivery_config_locked(self, conn, station_id: str) -> dict[str, Any]:
        row = conn.execute(
            "SELECT * FROM delivery_config WHERE station_id = ?", (station_id,)
        ).fetchone()
        if row is None:
            return {
                "station_id": station_id,
                "delivery_enabled": False,
                "desk_id": None,
                "desk_url": None,
                "handover_seq": 0,
                "updated_at": None,
            }
        return {
            "station_id": station_id,
            "delivery_enabled": row["enabled_us"] is not None,
            "desk_id": row["desk_id"],
            "desk_url": row["desk_url"],
            "handover_seq": row["handover_seq"],
            "updated_at": iso_utc(from_us(row["updated_us"]))
            if row["updated_us"]
            else None,
        }

    def _require_delivery_row_locked(self, conn, station_id: str) -> Any:
        row = conn.execute(
            "SELECT * FROM delivery_config WHERE station_id = ?", (station_id,)
        ).fetchone()
        if row is None or row["enabled_us"] is None:
            raise ApiError(
                409,
                "delivery_not_enabled",
                f"report delivery is not enabled for station {station_id!r}",
            )
        return row

    def _notification_json(self, row) -> dict[str, Any]:
        return {
            "notification_id": row["notification_id"],
            "station_id": row["station_id"],
            "category": row["category"],
            "report_id": row["report_id"],
            "status": row["status"],
            "adopted_at": iso_utc(from_us(row["adopted_us"]))
            if row["adopted_us"]
            else None,
            "desk_epoch": row["desk_epoch"],
            "assignment_seq": row["assignment_seq"],
            "assigned_desk": (
                {"desk_id": row["desk_id"], "desk_url": row["desk_url"]}
                if row["status"] == DELIVERY_PENDING
                else {
                    "desk_id": row["signed_desk_id"],
                    "desk_url": row["signed_desk_url"],
                }
            ),
            "signed_at": iso_utc(from_us(row["signed_us"]))
            if row["signed_us"]
            else None,
            "payload": json.loads(row["payload_json"]),
            "attempts": row["attempts"],
            "last_error": row["last_error"],
        }

    def configure_delivery(
        self,
        station_id: str,
        enabled: Optional[bool] = None,
        desk_id: Optional[str] = None,
        desk_url: Optional[str] = None,
    ) -> dict[str, Any]:
        """Enable/disable delivery and set the station's desk address.

        Enabling is the cut-in point: only reports adopted afterwards enqueue.
        Changing the desk on a station with pending notifications re-assigns
        them as of now (and bumps assignment_seq), so late responses to older
        requests are ignored.
        """

        self.get_station(station_id)
        if enabled is None:
            enabled = desk_url is not None
        if desk_url is not None and not desk_url.startswith(("http://", "https://")):
            raise ApiError(400, "invalid_desk_url", "desk_url must be an http(s) URL")
        now_us = to_us(self.now())
        with self.db.write() as conn:
            row = conn.execute(
                "SELECT * FROM delivery_config WHERE station_id = ?", (station_id,)
            ).fetchone()
            was_enabled = row is not None and row["enabled_us"] is not None
            new_desk_id = desk_id if desk_id is not None else (row["desk_id"] if row else None)
            new_desk_url = desk_url if desk_url is not None else (row["desk_url"] if row else None)
            handover_seq = row["handover_seq"] if row else 0
            enabled_us = None
            if enabled:
                enabled_us = row["enabled_us"] if was_enabled else now_us

            if row is None:
                conn.execute(
                    "INSERT INTO delivery_config (station_id, enabled_us, desk_id,"
                    " desk_url, handover_seq, updated_us) VALUES (?, ?, ?, ?, ?, ?)",
                    (station_id, enabled_us, new_desk_id, new_desk_url, handover_seq, now_us),
                )
            else:
                conn.execute(
                    "UPDATE delivery_config SET enabled_us = ?, desk_id = ?, desk_url = ?,"
                    " handover_seq = ?, updated_us = ? WHERE station_id = ?",
                    (enabled_us, new_desk_id, new_desk_url, handover_seq, now_us, station_id),
                )

            if enabled and not was_enabled:
                # (Re-)enabling opens a fresh epoch: pending notifications wait
                # for the (possibly still unset) desk of the new epoch, and
                # responses to requests issued before the cut stay unsigned.
                handover_seq += 1
                conn.execute(
                    "UPDATE delivery_config SET handover_seq = ? WHERE station_id = ?",
                    (handover_seq, station_id),
                )
                for nrow in conn.execute(
                    "SELECT seq FROM delivery_notifications WHERE station_id = ?"
                    " AND status = ?",
                    (station_id, DELIVERY_PENDING),
                ).fetchall():
                    conn.execute(
                        "UPDATE delivery_notifications SET desk_epoch = ?, desk_id = ?,"
                        " desk_url = ?, assignment_seq = assignment_seq + 1,"
                        " assigned_us = ?, next_retry_wall_us = NULL"
                        " WHERE seq = ?",
                        (handover_seq, new_desk_id, new_desk_url, now_us, nrow["seq"]),
                    )
            elif enabled and (new_desk_id, new_desk_url) != (
                row["desk_id"],
                row["desk_url"],
            ):
                for nrow in conn.execute(
                    "SELECT seq FROM delivery_notifications WHERE station_id = ?"
                    " AND status = ?",
                    (station_id, DELIVERY_PENDING),
                ).fetchall():
                    conn.execute(
                        "UPDATE delivery_notifications SET desk_id = ?, desk_url = ?,"
                        " assignment_seq = assignment_seq + 1, assigned_us = ?,"
                        " next_retry_wall_us = NULL WHERE seq = ?",
                        (new_desk_id, new_desk_url, now_us, nrow["seq"]),
                    )
            elif not enabled and was_enabled:
                # Disabling is the reverse of a handover: nothing in flight
                # from the old epoch may still sign.
                for nrow in conn.execute(
                    "SELECT seq FROM delivery_notifications WHERE station_id = ?"
                    " AND status = ?",
                    (station_id, DELIVERY_PENDING),
                ).fetchall():
                    conn.execute(
                        "UPDATE delivery_notifications SET assignment_seq = assignment_seq + 1,"
                        " next_retry_wall_us = NULL WHERE seq = ?",
                        (nrow["seq"],),
                    )
            return self._delivery_config_locked(conn, station_id)

    def handover_delivery(self, station_id: str, desk_id: str, desk_url: str) -> dict[str, Any]:
        """Hand the station over to a new duty desk.

        Everything still unsigned moves to the incoming desk; everything
        already signed stays with the desk that signed it.  The handover bumps
        the station's handover_seq and every pending notification's
        assignment_seq, so responses to pre-handover requests are discarded --
        also when the incoming desk happens to be the outgoing URL again.
        """

        self.get_station(station_id)
        if not desk_url.startswith(("http://", "https://")):
            raise ApiError(400, "invalid_desk_url", "desk_url must be an http(s) URL")
        if not desk_id:
            raise ApiError(400, "missing_desk_id", "desk_id is required")
        now_us = to_us(self.now())
        with self.db.write() as conn:
            row = self._require_delivery_row_locked(conn, station_id)
            handover_seq = row["handover_seq"] + 1
            pending_rows = conn.execute(
                "SELECT seq FROM delivery_notifications WHERE station_id = ?"
                " AND status = ?",
                (station_id, DELIVERY_PENDING),
            ).fetchall()
            for nrow in pending_rows:
                conn.execute(
                    "UPDATE delivery_notifications SET desk_epoch = ?, desk_id = ?,"
                    " desk_url = ?, assignment_seq = assignment_seq + 1,"
                    " assigned_us = ?, next_retry_wall_us = NULL WHERE seq = ?",
                    (handover_seq, desk_id, desk_url, now_us, nrow["seq"]),
                )
            conn.execute(
                "UPDATE delivery_config SET desk_id = ?, desk_url = ?, handover_seq = ?,"
                " updated_us = ? WHERE station_id = ?",
                (desk_id, desk_url, handover_seq, now_us, station_id),
            )
            conn.execute(
                "INSERT INTO delivery_handovers (station_id, handover_seq, from_desk_id,"
                " from_desk_url, to_desk_id, to_desk_url, created_us, reassigned)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    station_id,
                    handover_seq,
                    row["desk_id"],
                    row["desk_url"],
                    desk_id,
                    desk_url,
                    now_us,
                    len(pending_rows),
                ),
            )
            return {
                "station_id": station_id,
                "handover_seq": handover_seq,
                "from_desk": {"desk_id": row["desk_id"], "desk_url": row["desk_url"]}
                if row["desk_id"] or row["desk_url"]
                else None,
                "to_desk": {"desk_id": desk_id, "desk_url": desk_url},
                "pending_reassigned": len(pending_rows),
                "handed_over_at": iso_utc(from_us(now_us)),
            }

    def delivery_status(self, station_id: str) -> dict[str, Any]:
        self.get_station(station_id)
        with self.db.read() as conn:
            config = self._delivery_config_locked(conn, station_id)
            rows = conn.execute(
                "SELECT * FROM delivery_notifications WHERE station_id = ?"
                " ORDER BY seq",
                (station_id,),
            ).fetchall()
            handovers = conn.execute(
                "SELECT * FROM delivery_handovers WHERE station_id = ?"
                " ORDER BY handover_seq DESC LIMIT 1",
                (station_id,),
            ).fetchall()
        pending = [self._notification_json(r) for r in rows if r["status"] == DELIVERY_PENDING]
        signed = [self._notification_json(r) for r in rows if r["status"] == DELIVERY_SIGNED]
        last_handover = None
        if handovers:
            h = handovers[0]
            last_handover = {
                "handover_seq": h["handover_seq"],
                "from_desk": {"desk_id": h["from_desk_id"], "desk_url": h["from_desk_url"]}
                if h["from_desk_id"] or h["from_desk_url"]
                else None,
                "to_desk": {"desk_id": h["to_desk_id"], "desk_url": h["to_desk_url"]},
                "pending_reassigned": h["reassigned"],
                "at": iso_utc(from_us(h["created_us"])) if h["created_us"] else None,
            }
        return {
            **config,
            "pending_count": len(pending),
            "signed_count": len(signed),
            "pending": pending,
            "signed": signed,
            "last_handover": last_handover,
        }

    def list_delivery_notifications(
        self, station_id: str, status: Optional[str] = None
    ) -> list[dict[str, Any]]:
        self.get_station(station_id)
        if status not in (None, DELIVERY_PENDING, DELIVERY_SIGNED):
            raise ApiError(400, "invalid_status", "status must be 'pending' or 'signed'")
        sql = "SELECT * FROM delivery_notifications WHERE station_id = ?"
        args: list[Any] = [station_id]
        if status is not None:
            sql += " AND status = ?"
            args.append(status)
        sql += " ORDER BY seq"
        with self.db.read() as conn:
            rows = conn.execute(sql, args).fetchall()
        return [self._notification_json(r) for r in rows]

    def delivery_assignments(self) -> list[dict[str, Any]]:
        """One entry per station desk that has work to deliver.

        The outbox worker does not pick the list itself; it is computed here
        with the same predicates the delivery transaction re-validates, so a
        stale view can only cause a harmless no-op.
        """

        with self.db.read() as conn:
            rows = conn.execute(
                "SELECT c.station_id, c.desk_id, c.desk_url, c.handover_seq,"
                " MIN(n.seq) AS head_seq"
                " FROM delivery_config c JOIN delivery_notifications n"
                "   ON n.station_id = c.station_id"
                " WHERE c.enabled_us IS NOT NULL AND n.status = ?"
                "   AND c.desk_url IS NOT NULL"
                "   AND n.desk_epoch = c.handover_seq"
                " GROUP BY c.station_id, c.desk_id, c.desk_url, c.handover_seq",
                (DELIVERY_PENDING,),
            ).fetchall()
        return [dict(r) for r in rows]

    def next_delivery(
        self, station_id: str, *, ignore_backoff: bool = False
    ) -> Optional[dict[str, Any]]:
        """The oldest unsigned notification for a station, if it may be sent.

        Sending is serial per station: only the head (lowest seq) unsigned
        notification is ever offered.  A station with no configured desk keeps
        its notifications pending and simply has nothing to send.
        """

        with self.db.read() as conn:
            config = conn.execute(
                "SELECT * FROM delivery_config WHERE station_id = ?", (station_id,)
            ).fetchone()
            if config is None or config["enabled_us"] is None or not config["desk_url"]:
                return None
            row = conn.execute(
                "SELECT * FROM delivery_notifications WHERE station_id = ? AND status = ?"
                " ORDER BY seq LIMIT 1",
                (station_id, DELIVERY_PENDING),
            ).fetchone()
            if row is None or row["desk_epoch"] != config["handover_seq"]:
                return None
            if not ignore_backoff and row["next_retry_wall_us"] is not None:
                wall_now = int(datetime.now(UTC).timestamp() * 1_000_000)
                if wall_now < row["next_retry_wall_us"]:
                    return None
        return {
            "notification_id": row["notification_id"],
            "station_id": row["station_id"],
            "desk_id": config["desk_id"],
            "desk_url": config["desk_url"],
            "desk_epoch": config["handover_seq"],
            "assignment_seq": row["assignment_seq"],
            "attempt_no": row["attempts"] + 1,
            "payload": json.loads(row["payload_json"]),
        }

    def delivery_attempt_result(
        self, notification_id: str, outcome: dict[str, Any]
    ) -> dict[str, Any]:
        """Apply the result of one HTTP delivery attempt.

        ``outcome`` comes from the transport (``delivery.py``) and names the
        assignment the request was issued under.  Only a 2xx reply echoing the
        exact notification id -- under the *same* current assignment -- signs
        the notification.  Anything else (timeout, non-2xx, wrong or missing
        id, or a reply issued under an older assignment) leaves it pending and
        the outbox keeps retrying the same notification id.
        """

        now_us = to_us(self.now())
        wall_now = int(datetime.now(UTC).timestamp() * 1_000_000)
        with self.db.write() as conn:
            row = conn.execute(
                "SELECT * FROM delivery_notifications WHERE notification_id = ?",
                (notification_id,),
            ).fetchone()
            if row is None:
                raise ApiError(
                    404, "unknown_notification", f"notification {notification_id!r} not found"
                )
            if row["status"] == DELIVERY_SIGNED:
                return {
                    "notification_id": notification_id,
                    "status": DELIVERY_SIGNED,
                    "already_signed": True,
                    "signed_by": {
                        "desk_id": row["signed_desk_id"],
                        "desk_url": row["signed_desk_url"],
                    },
                    "signed_epoch": row["signed_epoch"],
                }

            config = conn.execute(
                "SELECT * FROM delivery_config WHERE station_id = ?",
                (row["station_id"],),
            ).fetchone()
            # Only the station's oldest unsigned notification may ever sign:
            # delivery is strictly in adoption order.  A reply that somehow
            # names a later notification is ignored until the head is signed.
            is_head = (
                conn.execute(
                    "SELECT seq FROM delivery_notifications WHERE station_id = ?"
                    " AND status = ? ORDER BY seq LIMIT 1",
                    (row["station_id"], DELIVERY_PENDING),
                ).fetchone()["seq"]
                == row["seq"]
            )
            # May this reply sign anything at all?  It must have been issued for
            # this very notification under the very assignment that is current
            # now; handovers and desk changes move the notification's own
            # snapshot, so a reply issued before them no longer matches.
            try:
                same_assignment = (
                    is_head
                    and int(outcome.get("desk_epoch", -1)) == row["desk_epoch"]
                    and int(outcome.get("assignment_seq", -1)) == row["assignment_seq"]
                    and outcome.get("desk_id") == row["desk_id"]
                    and outcome.get("desk_url") == row["desk_url"]
                    and config is not None
                    and config["handover_seq"] == row["desk_epoch"]
                    and config["enabled_us"] is not None
                )
            except (TypeError, ValueError):
                same_assignment = False
            success = bool(outcome.get("ok")) and outcome.get("echoed_id") == notification_id
            attempts = row["attempts"] + 1

            if success and same_assignment:
                signed_at = int(outcome.get("received_wall_us") or wall_now)
                conn.execute(
                    "UPDATE delivery_notifications SET status = ?, signed_us = ?,"
                    " signed_epoch = ?, signed_desk_id = ?, signed_desk_url = ?,"
                    " attempts = ?, last_attempt_us = ?, last_attempt_wall_us = ?,"
                    " last_error = NULL, next_retry_wall_us = NULL"
                    " WHERE seq = ?",
                    (
                        DELIVERY_SIGNED,
                        now_us,
                        row["desk_epoch"],
                        row["desk_id"],
                        row["desk_url"],
                        attempts,
                        now_us,
                        signed_at,
                        row["seq"],
                    ),
                )
                return {
                    "notification_id": notification_id,
                    "status": DELIVERY_SIGNED,
                    "already_signed": False,
                    "signed_by": {"desk_id": row["desk_id"], "desk_url": row["desk_url"]},
                    "signed_epoch": row["desk_epoch"],
                }

            if same_assignment:
                if outcome.get("error"):
                    error = outcome["error"]
                elif outcome.get("ok"):
                    error = "desk echoed a wrong or missing notification id"
                else:
                    error = "desk did not acknowledge this notification id"
            elif not is_head:
                error = "ignored reply for a notification that is not next in line"
            else:
                error = (
                    "ignored reply issued under a stale assignment"
                    f" (epoch {outcome.get('desk_epoch')},"
                    f" assignment {outcome.get('assignment_seq')})"
                )
            backoff = self._delivery_backoff_us(attempts)
            conn.execute(
                "UPDATE delivery_notifications SET attempts = ?, last_attempt_us = ?,"
                " last_attempt_wall_us = ?, last_error = ?, next_retry_wall_us = ?"
                " WHERE seq = ?",
                (attempts, now_us, wall_now, error, wall_now + backoff, row["seq"]),
            )
            return {
                "notification_id": notification_id,
                "status": DELIVERY_PENDING,
                "already_signed": False,
                "retry_in_seconds": round(backoff / 1_000_000, 3),
                "error": error,
                "stale_assignment": not same_assignment,
                "out_of_order": not is_head,
            }

    @staticmethod
    def _delivery_backoff_us(attempts: int) -> int:
        # Real time, not the simulated clock: retry pacing must make progress
        # against a live desk even when the demo clock is frozen.
        seconds = min(0.25 * (2 ** max(attempts - 1, 0)), 5.0)
        return int(seconds * 1_000_000)
