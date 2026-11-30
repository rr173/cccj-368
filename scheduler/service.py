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

            response: dict[str, Any] = {"claim": None, "observed_at": iso_utc(now)}
            # The station's device runs one self-check at a time: while any
            # lease of this station is still valid, no new claim is handed out.
            busy = conn.execute(
                "SELECT 1 FROM attempts a JOIN tasks t ON t.task_id = a.task_id"
                " WHERE t.station_id = ? AND a.closed = ? AND a.lease_until_us > ? LIMIT 1",
                (station_id, CLOSED_OPEN, now_us),
            ).fetchone()
            if busy is None:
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
