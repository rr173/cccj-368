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

-- ---------------------------------------------------------------------------
-- Maintenance work orders
--
-- A work order is submitted for a set of stations and immediately suppresses
-- *new* routine self-check claims for them.  It may not start until every
-- station is free of a valid routine lease and of an earlier active work
-- order.  After start, each station is handed back by a qualified trial run.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS work_orders (
    order_seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    work_order_id      TEXT NOT NULL UNIQUE,
    stations_json      TEXT NOT NULL,       -- canonical JSON array, sorted
    fingerprint        TEXT NOT NULL,       -- idempotency: station set only
    description        TEXT,
    status             TEXT NOT NULL,       -- waiting | started | completed | cancelled
    submitted_us       INTEGER NOT NULL,
    start_requested_us INTEGER,
    started_us         INTEGER,
    cancelled_us       INTEGER,
    completed_us       INTEGER
);
CREATE INDEX IF NOT EXISTS work_orders_status ON work_orders (status, order_seq);

-- One row per station in a work order.  returned_us is set exactly when the
-- station is handed back (only a qualified trial run does that).
CREATE TABLE IF NOT EXISTS work_order_stations (
    work_order_id TEXT NOT NULL,
    station_id    TEXT NOT NULL,
    position      INTEGER NOT NULL,
    returned_us   INTEGER,
    PRIMARY KEY (work_order_id, station_id)
);
CREATE INDEX IF NOT EXISTS work_order_stations_station
    ON work_order_stations (station_id, work_order_id);

-- Trial-run rounds.  A round accepts at most one result.  Starting a new round
-- supersedes the current undecided one; the old round's round_id can no longer
-- be reported to.  A qualified round hands the station back; a failed round
-- leaves it in maintenance and requires a new round.
CREATE TABLE IF NOT EXISTS work_order_rounds (
    round_row_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    work_order_id      TEXT NOT NULL,
    station_id         TEXT NOT NULL,
    round_no           INTEGER NOT NULL,
    round_id           TEXT NOT NULL,
    state              TEXT NOT NULL,       -- active | qualified | failed | superseded
    started_us         INTEGER NOT NULL,
    decided_us         INTEGER,
    accepted_report_id TEXT,
    UNIQUE (work_order_id, station_id, round_no),
    UNIQUE (work_order_id, station_id, round_id)
);
CREATE INDEX IF NOT EXISTS work_order_rounds_lookup
    ON work_order_rounds (work_order_id, station_id, round_no);

-- Idempotency ledger for accepted trial-run reports.  Rows survive new rounds,
-- returns, order completion and service restarts, so an accepted report can
-- always be replayed verbatim and a changed body under the same id conflicts.
CREATE TABLE IF NOT EXISTS work_order_reports (
    report_id      TEXT PRIMARY KEY,
    fingerprint    TEXT NOT NULL,
    work_order_id  TEXT NOT NULL,
    station_id     TEXT NOT NULL,
    round_id       TEXT NOT NULL,
    round_no       INTEGER NOT NULL,
    outcome        TEXT NOT NULL,           -- qualified | failed
    result_json    TEXT,
    response_json  TEXT NOT NULL,
    accepted_us    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS work_order_reports_lookup
    ON work_order_reports (work_order_id, station_id, round_no);

-- ---------------------------------------------------------------------------
-- HTTP report delivery to duty desks
--
-- Delivery is enabled per station by the duty officer.  From that moment every
-- *newly accepted* routine self-check report and maintenance trial report is
-- written to delivery_notifications in the same transaction that accepts it.
-- Notifications already signed stay with the desk that signed them; pending
-- ones are re-assigned when the station's desk changes or a handover is made.
--
-- desk_epoch is the station's handover_seq at assignment time.  assignment_seq
-- is bumped on every re-assignment (desk change or handover), so a response to
-- a request issued under an older assignment can never sign the notification,
-- even if the desk address is later the same again.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS delivery_config (
    station_id   TEXT PRIMARY KEY,
    enabled_us   INTEGER,                 -- NULL = delivery disabled
    desk_id      TEXT,
    desk_url     TEXT,
    handover_seq INTEGER NOT NULL DEFAULT 0,
    updated_us   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS delivery_notifications (
    seq                  INTEGER PRIMARY KEY AUTOINCREMENT,
    notification_id      TEXT NOT NULL UNIQUE,
    station_id           TEXT NOT NULL,
    category             TEXT NOT NULL,    -- routine_self_check | maintenance_trial
    report_id            TEXT NOT NULL,
    payload_json         TEXT NOT NULL,
    adopted_us           INTEGER NOT NULL,
    desk_epoch           INTEGER NOT NULL,
    desk_id              TEXT,
    desk_url             TEXT,
    assignment_seq       INTEGER NOT NULL DEFAULT 1,
    assigned_us          INTEGER NOT NULL,
    status               TEXT NOT NULL DEFAULT 'pending',  -- pending | signed
    signed_us            INTEGER,
    signed_epoch         INTEGER,
    signed_desk_id       TEXT,
    signed_desk_url      TEXT,
    attempts             INTEGER NOT NULL DEFAULT 0,
    last_attempt_us      INTEGER,
    last_attempt_wall_us INTEGER,
    last_error           TEXT,
    next_retry_wall_us   INTEGER,
    UNIQUE (station_id, category, report_id)
);
CREATE INDEX IF NOT EXISTS delivery_notifications_order
    ON delivery_notifications (station_id, status, seq);
CREATE INDEX IF NOT EXISTS delivery_notifications_epoch
    ON delivery_notifications (station_id, status, desk_epoch);

CREATE TABLE IF NOT EXISTS delivery_handovers (
    handover_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id      TEXT NOT NULL,
    handover_seq    INTEGER NOT NULL,
    from_desk_id    TEXT,
    from_desk_url   TEXT,
    to_desk_id      TEXT,
    to_desk_url     TEXT,
    created_us      INTEGER NOT NULL,
    reassigned      INTEGER NOT NULL,
    UNIQUE (station_id, handover_seq)
);

-- ---------------------------------------------------------------------------
-- Sensor registry, work-order provisioning, installations and batch recalls
--
-- A sensor serial belongs to exactly one batch.  Stock of one batch is
-- interchangeable: provisioning reserves one unit of *quota* per planned
-- position, and the crew later installs any qualified in-stock serial of the
-- planned batch against that reservation.  Recalls are per batch: in-stock
-- units are quarantined, unused reservations lapse, installed units stay in
-- place (and hold the station's routine dispatch) until they are swapped out.
-- ---------------------------------------------------------------------------

-- Known batches; a row appears on first registration or on recall.
-- recalled_us is set exactly once and never cleared.
CREATE TABLE IF NOT EXISTS batches (
    batch_id             TEXT PRIMARY KEY,
    first_seen_us        INTEGER NOT NULL,
    recalled_us          INTEGER,
    recall_reason        TEXT,
    recall_effects_json  TEXT     -- counts frozen at recall time, for replay
);

-- Sensor registry.  status: in_stock | installed | quarantined.
CREATE TABLE IF NOT EXISTS sensors (
    serial        TEXT PRIMARY KEY,
    batch_id      TEXT NOT NULL,
    status        TEXT NOT NULL,
    registered_us INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS sensors_batch ON sensors (batch_id, status);

-- Provisioning plan: one row per (work order, station, position).  The batch
-- may be changed by a later application; the row itself is never deleted.
CREATE TABLE IF NOT EXISTS work_order_parts (
    work_order_id TEXT NOT NULL,
    station_id    TEXT NOT NULL,
    position      TEXT NOT NULL,
    batch_id      TEXT NOT NULL,
    created_us    INTEGER NOT NULL,
    updated_us    INTEGER NOT NULL,
    PRIMARY KEY (work_order_id, station_id, position)
);
CREATE INDEX IF NOT EXISTS work_order_parts_station
    ON work_order_parts (station_id, work_order_id);

-- Stock reservations: one row per requirement instance.  A new or changed
-- requirement takes one unit of in-stock quota (state active) until the work
-- order installs a physical unit (used), the plan is re-batched or the order
-- is cancelled (released), or the batch is recalled (lapsed).
CREATE TABLE IF NOT EXISTS part_reservations (
    reservation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    work_order_id  TEXT NOT NULL,
    station_id     TEXT NOT NULL,
    position       TEXT NOT NULL,
    batch_id       TEXT NOT NULL,
    state          TEXT NOT NULL,   -- active | used | released | lapsed
    request_id     TEXT NOT NULL,
    created_us     INTEGER NOT NULL,
    closed_us      INTEGER
);
-- At most one active reservation per planned position.
CREATE UNIQUE INDEX IF NOT EXISTS part_reservations_one_active
    ON part_reservations (work_order_id, station_id, position) WHERE state = 'active';
CREATE INDEX IF NOT EXISTS part_reservations_batch
    ON part_reservations (batch_id, state);
CREATE INDEX IF NOT EXISTS part_reservations_order
    ON part_reservations (work_order_id, station_id, position);

-- Idempotency ledger for provisioning applications.
CREATE TABLE IF NOT EXISTS part_requests (
    request_id    TEXT PRIMARY KEY,
    fingerprint   TEXT NOT NULL,
    work_order_id TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_us    INTEGER NOT NULL
);

-- Installation ledger: one row per performed swap; also the idempotency
-- ledger for install requests (request_id + content fingerprint).
CREATE TABLE IF NOT EXISTS installations (
    install_seq    INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id     TEXT NOT NULL UNIQUE,
    fingerprint    TEXT NOT NULL,
    work_order_id  TEXT NOT NULL,
    station_id     TEXT NOT NULL,
    position       TEXT NOT NULL,
    batch_id       TEXT NOT NULL,
    reservation_id INTEGER NOT NULL,
    old_serial     TEXT,
    new_serial     TEXT NOT NULL,
    installed_us   INTEGER NOT NULL,
    response_json  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS installations_station
    ON installations (station_id, position, install_seq);
CREATE INDEX IF NOT EXISTS installations_order
    ON installations (work_order_id, install_seq);

-- Current assembly: the serial physically sitting in each (station, position)
-- right now.  Rows survive order completion and recalls; a swap replaces them.
CREATE TABLE IF NOT EXISTS assembly (
    station_id   TEXT NOT NULL,
    position     TEXT NOT NULL,
    serial       TEXT NOT NULL,
    batch_id     TEXT NOT NULL,
    install_seq  INTEGER NOT NULL,
    installed_us INTEGER NOT NULL,
    PRIMARY KEY (station_id, position)
);
CREATE UNIQUE INDEX IF NOT EXISTS assembly_serial ON assembly (serial);
CREATE INDEX IF NOT EXISTS assembly_batch ON assembly (batch_id);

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
