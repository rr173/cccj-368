# Station self-check scheduler

A small service that schedules daily equipment self-checks for observation
stations spread across time zones, hands them to a backend executor and records
what happened. Python + FastAPI + SQLite, with a simulated local executor (no
real hardware).

## Run it

```bash
# dependencies (or use the vendored copies already in ./_vendor_libs)
pip install -r requirements.txt

python run.py                 # serves http://127.0.0.1:8000, docs at /docs
```

Environment variables: `SCHEDULER_DB` (default `scheduler.sqlite3`),
`SCHEDULER_LEASE_SECONDS` (default `300`), `PORT` (default `8000`).

```bash
# tests
PYTHONPATH=$PWD/_vendor_libs:$PWD python -m pytest -q

# re-runnable clock-rollback demo (controls its own clock; no real DST needed)
PYTHONPATH=$PWD/_vendor_libs:$PWD python demo/clock_rollback_demo.py
```

`./_vendor_libs` holds the exact wheels this repo was built against, extracted
in place, so the project runs without a network install.

## Concepts

* **Station** — fixed IANA timezone (`America/New_York`, `Pacific/Auckland`, …).
* **Check** — a named self-check that belongs to one station.
* **Rule version** — an append-only schedule: weekdays (ISO 1–7), local
  `HH:MM`, an execution duration in minutes and the **local effective date**.
  Old versions are never edited or deleted.
* **Occurrence** — one firing of a check on one local date. Identity:
  `(station, check, local_date, slot)` where `slot` is 1 for the first firing
  and 2 for the second firing of a repeated hour. Agreed UTC time and deadline
  are fields of that identity, so a rule change never re-identifies a task.
* **Lease / attempt** — a grant of a task to an executor with a token. Every
  grant is a new attempt; the token is never reissued.

### Rule selection for a local date

The winning version is the one with the **latest effective local date** that is
`<=` the date; if several share that effective date, the **last submitted**
version wins (ordered by the autoincrement `rule_id`, so it stays correct even
when the clock is moved backwards). That winner's weekday set alone decides
whether the date fires; there is no fallback to older rules. If no version is
effective yet, the date is not scheduled at all.

### Time-zone handling

* Wall times are resolved with `fold=0/1` and validated by round-tripping
  through `ZoneInfo`. Clock changes therefore fall out naturally:
  * local time does not exist (spring-forward gap) → the ledger shows
    `status: "skipped"`, `reason: "local_time_nonexistent"`, no UTC time, no task;
  * local time occurs twice (fall-back) → **two** occurrences, ordered by UTC,
    each independently claimable and reportable.
* The execution deadline is `agreed UTC instant + duration_minutes`.

### Freezing: what rule changes may and may not touch

A task is **frozen** the moment it is claimed, and after it completes or misses.
Frozen rows keep their UTC time, deadline, wall time and execution record
forever. Everything else is re-derived from the current winning rule on every
operation:

| Situation | Behaviour |
| --- | --- |
| New rule moves the wall time | Unclaimed occurrences move; claimed/completed/missed ones stay |
| New rule adds a repeated-hour second firing | A new slot-2 occurrence appears if unclaimed |
| New rule removes the repeated hour / weekday | Unclaimed occurrences disappear; frozen ones stay |
| Completed occurrence | Never dispatched again, whatever the new rule says |
| Frozen occurrence no longer produced by the rule | Still shown, flagged `detached_from_current_rule: true` |

So: same local date, first occurrence already claimed → it keeps its original
task and UTC time even when the rule changes the wall time. The repeated-hour
second occurrence is handled by exactly the same rules, independently.

### Claiming (executor side)

`POST /api/stations/{station}/claims` with a `request_id`:

* only tasks with `now >= agreed UTC` and `now < deadline` are eligible;
* while any lease of the station is still valid, the single station device is
  busy and the request returns `claim: null`;
* among eligible tasks it picks the earliest agreed UTC, then check id, then slot;
* the lease lasts the configured `lease_seconds`, capped at the task deadline;
* the request id is idempotent: the same body replays the stored response
  (including an empty one); a different body under the same id is rejected 409.

### Reporting and reclaiming

`POST /api/stations/{station}/tasks/{id}/reports` with the current token:

* accepted only from the **current, valid** attempt (newest attempt number,
  not closed, `now < lease_until`, `now < deadline`);
* an accepted report is idempotent on `report_id`: resending identical content
  replays it, changing the content under the same id is rejected 409;
* stale tokens are rejected once the lease has expired or a newer claim exists.

When a lease expires but the deadline has not been reached, the task is handed
out again **with the same task id** and a fresh token (attempt number + 1). The
old token can no longer report or release. `POST …/releases` is the voluntary
equivalent for an executor that gives up early. Both right endpoints are
exclusive: at `now >= lease_until` the lease is dead, at `now >= deadline` the
task is `missed` and can never be claimed or reported again.

### Consistency and restart

Every write runs in a SQLite `BEGIN IMMEDIATE` transaction, so concurrent rule
submissions, claims and reports have a single serial order. Tasks, leases,
attempts, idempotency ledgers and the simulated clock offset all live in
SQLite; restarting the service (or another process opening the same file)
resumes with the same tasks, tokens and eviction state.

## HTTP API

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/health` | liveness, server clock, lease length |
| GET/POST | `/api/stations` | list / register stations |
| GET/POST | `/api/stations/{s}/checks` | list / register checks |
| GET | `/api/stations/{s}/rules` | all rule versions |
| POST | `/api/stations/{s}/checks/{c}/rules` | submit a new rule version |
| GET | `/api/stations/{s}/ledger?start_date=&end_date=&check_id=` | execution table (also `/execution-table`) |
| POST | `/api/stations/{s}/claims` | claim one due self-check |
| GET | `/api/stations/{s}/tasks/{id}` | one task with attempts and result |
| POST | `/api/stations/{s}/tasks/{id}/reports` | report completion |
| POST | `/api/stations/{s}/tasks/{id}/releases` | hand a lease back |
| GET/POST | `/api/clock` | simulated clock (demo/testing aid) |

### Example

```bash
curl -X POST localhost:8000/api/stations -H 'content-type: application/json' \
  -d '{"station_id":"NORD-1","name":"Nordic 1","timezone":"America/New_York"}'
curl -X POST localhost:8000/api/stations/NORD-1/checks -H 'content-type: application/json' \
  -d '{"check_id":"TEMP","name":"Thermometer self-check"}'
curl -X POST localhost:8000/api/stations/NORD-1/checks/TEMP/rules \
  -H 'content-type: application/json' \
  -d '{"weekdays":[7],"local_hour":1,"local_minute":30,
       "duration_minutes":180,"effective_local_date":"2026-11-01"}'
curl 'localhost:8000/api/stations/NORD-1/ledger?start_date=2026-11-01&end_date=2026-11-01'
```

The ledger entry for each occurrence contains: check, local date, occurrence
number, local wall time, agreed UTC time, deadline, status
(`pending|claimed|completed|missed|skipped`), task id, `waiting_for_reclaim`,
every attempt (with lease end and closure reason) and the **accepted report**
(report id, attempt, completion time, self-check result).

## The demo

`demo/clock_rollback_demo.py` starts a real uvicorn server on a temporary
database and walks through `America/New_York` 2026-11-01:

1. 01:30 local is scheduled; it occurs twice → two tasks at 05:30Z and 06:30Z.
2. `exec-a` claims and completes the first.
3. `exec-b` claims the second, then drops offline.
4. A new rule (01:15 local, 90 min) is submitted — the claimed task keeps
   06:30Z and its original deadline; an unclaimed check does move.
5. After the lease expires, `exec-c` reclaims the **same task id** with a new
   token; `exec-b`'s stale token is rejected.
6. The final ledger shows both occurrences completed and which report was
   accepted.

All time control is via `POST /api/clock`, so it does not wait for a real DST
change and is safe to re-run (it deletes its own demo database first).
