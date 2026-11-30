"""SQLite schema and connection management.

Every write runs under ``BEGIN IMMEDIATE``; SQLite serializes those, so claims,
reports and rule submissions have one total order even with many worker threads
or several service processes on the same database file.  All resumable state
(tasks, leases, attempt tokens, idempotency ledgers, simulated clock offset)
lives in SQLite, so a restart loses nothing.
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone

UTC = timezone.utc

SCHEMA = """
CREATE TABLE IF NOT EXISTS stations (
    station_id   TEXT PRIMARY KEY,
    name         TEXT NOT NULL,
    timezone     TEXT NOT NULL,
    created_us   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS checks (
    station_id   TEXT NOT NULL,
    check_id     TEXT NOT NULL,
    name         TEXT NOT NULL,
    created_us   INTEGER NOT NULL,
    PRIMARY KEY (station_id, check_id)
);

-- Append-only rule versions.  Rows are never updated or deleted.
CREATE TABLE IF NOT EXISTS rules (
    rule_id              INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id           TEXT NOT NULL,
    check_id             TEXT NOT NULL,
    weekdays             TEXT NOT NULL,   -- JSON int array, ISO 1..7
    local_hour           INTEGER NOT NULL,
    local_minute         INTEGER NOT NULL,
    duration_minutes     INTEGER NOT NULL,
    effective_local_date TEXT NOT NULL,   -- YYYY-MM-DD, station local
    submitted_us         INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS rules_lookup
    ON rules (station_id, check_id, effective_local_date, submitted_us, rule_id);

-- One row per materialized occurrence: (station, check, local_date, slot).
-- slot 0 = first (or only) firing, slot 1 = repeated hour on a fall-back day.
CREATE TABLE IF NOT EXISTS tasks (
    task_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id    TEXT NOT NULL,
    check_id      TEXT NOT NULL,
    local_date    TEXT NOT NULL,
    slot          INTEGER NOT NULL,
    utc_start_us  INTEGER NOT NULL,
    deadline_us   INTEGER NOT NULL,
    local_hour    INTEGER NOT NULL,
    local_minute  INTEGER NOT NULL,
    rule_id       INTEGER,
    state         TEXT NOT NULL,          -- pending | claimed | completed | missed
    frozen        INTEGER NOT NULL DEFAULT 0,  -- claimed or missed: never re-derived
    result_json   TEXT,
    completed_us  INTEGER,
    created_us    INTEGER NOT NULL,
    UNIQUE (station_id, check_id, local_date, slot)
);
CREATE INDEX IF NOT EXISTS tasks_pick
    ON tasks (station_id, state, utc_start_us, deadline_us);

-- Every lease grant.  Tokens are never reissued; a reclaim adds a new row.
CREATE TABLE IF NOT EXISTS attempts (
    attempt_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id        INTEGER NOT NULL,
    attempt_no     INTEGER NOT NULL,
    token          TEXT NOT NULL UNIQUE,
    executor_id    TEXT,
    granted_us     INTEGER NOT NULL,
    lease_until_us INTEGER NOT NULL,
    closed         TEXT NOT NULL DEFAULT 'open',  -- open | completed | expired | superseded
    closed_us      INTEGER,
    result_json    TEXT,
    report_id      TEXT,
    UNIQUE (task_id, attempt_no)
);
CREATE INDEX IF NOT EXISTS attempts_task ON attempts (task_id, attempt_no);
CREATE INDEX IF NOT EXISTS attempts_open ON attempts (closed, lease_until_us);

-- Idempotency ledger for claim requests; may cache an empty result.
CREATE TABLE IF NOT EXISTS claims (
    request_id     TEXT PRIMARY KEY,
    fingerprint    TEXT NOT NULL,
    task_id        INTEGER,
    attempt_id     INTEGER,
    response_json  TEXT NOT NULL,
    created_us     INTEGER NOT NULL
);

-- Idempotency ledger for accepted completion reports.
CREATE TABLE IF NOT EXISTS reports (
    report_id      TEXT PRIMARY KEY,
    fingerprint    TEXT NOT NULL,
    task_id        INTEGER NOT NULL,
    attempt_id     INTEGER NOT NULL,
    response_json  TEXT NOT NULL,
    created_us     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


def to_us(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.astimezone(UTC).timestamp() * 1_000_000)


def from_us(value: int) -> datetime:
    return datetime.fromtimestamp(value / 1_000_000, tz=UTC)


class Database:
    """Connection-per-thread wrapper around one SQLite file."""

    def __init__(self, path: str):
        self.path = path
        self._local = threading.local()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(SCHEMA)
            conn.execute(
                "INSERT OR IGNORE INTO meta (key, value) VALUES ('schema_version', '1')"
            )
        finally:
            conn.close()

    def conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._connect()
            self._local.conn = conn
        return conn

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    @contextmanager
    def write(self):
        """Serialized immediate transaction; commits or rolls back."""

        conn = self.conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")

    @contextmanager
    def read(self):
        conn = self.conn()
        conn.execute("BEGIN")
        try:
            yield conn
        finally:
            conn.execute("COMMIT")
