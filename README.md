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

# re-runnable maintenance handover demo (work orders over real HTTP)
PYTHONPATH=$PWD/_vendor_libs:$PWD python demo/maintenance_handover_demo.py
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

## Maintenance work orders

Several stations are sometimes taken offline for joint service. A **work
order** covers a named set of existing stations and coordinates the handover.
Submitting an order is the point at which new routine self-check claims stop;
handing a station back is what lets them resume.

### Submitting (duty officer)

`POST /api/work-orders` with `{work_order_id, stations: [...], description?}`:

* every station must already exist (404 otherwise);
* the order is accepted with `status: "waiting"` and **immediately** suppresses
  new routine claims on all of its stations;
* an idempotent resubmission is keyed on `(work_order_id, station set)` and
  replays the original order; the same id with a **different** set is rejected
  409 (`work_order_conflict`). The set is compared as a set: order and
  duplicates do not matter.

### Routine claims while held

Routine self-checks keep their original clock and ledger: a task that reaches
its deadline during maintenance is still booked `missed`. What the order
changes is only *new* claims:

* leases that were already valid when the order was submitted can still report,
  release voluntarily, or expire normally;
* the station's single-device rule is unchanged — a valid lease still reserves
  the station;
* after the station is handed back, routine tasks whose deadline has not yet
  passed can be claimed again.

`GET /api/stations/{s}/dispatch` reports whether routine dispatch is paused for
that station, by which order and why (`work_order_waiting`,
`work_order_maintenance`). The claim response carries the same
`dispatch_hold` object, or `null`.

### Reading an order

`GET /api/work-orders/{id}` returns the order's `status`
(`waiting|started|completed|cancelled`), timestamps and a `stations_detail`
entry per station:

```json
{
  "station_id": "ALP-2",
  "returned": false,
  "returned_at": null,
  "reports": 1,
  "current_round": {"round_id": "alp-round-2", "round_no": 2, "state": "active"},
  "rounds": [{"round_id": "alp-round-1", "round_no": 1, "state": "failed"},
             {"round_id": "alp-round-2", "round_no": 2, "state": "active"}]
}
```

### Starting (group confirmation)

`POST /api/work-orders/{id}/start` returns `started: true` only when, for
**every** station in the order:

* no routine lease is still valid, and
* no earlier-submitted, **non-cancelled** order still holds that station (an
  order that is still waiting holds all of its stations; a started one holds
  each station until it has been handed back).

Otherwise it returns `started: false`, `status: "waiting"` and a `blockers`
list. Nothing is granted partially: the check and the transition to
`started` run in one transaction, so either the whole group starts or none of
it does. Disjoint orders start independently. A `waiting` order can be
cancelled (`POST …/cancel`), which frees its hold; a `started` order is closed
only by handing every station back.

### Trial runs and hand-back

After start, for each station that has not yet been handed back:

1. `POST /api/work-orders/{id}/stations/{s}/rounds` starts a trial-run round
   (`{round_id?}`, generated when omitted). Starting a new round supersedes the
   current undecided round.
2. `POST /api/work-orders/{id}/reports` with
   `{work_order_id, station_id, round_id, report_id, outcome, result?}` submits
   the simulated trial result. Reporting under a fresh `round_id` opens that
   round (equivalent to calling the round endpoint first). Exactly one result
   is accepted per round (`outcome` is `qualified` or `failed`):
   * `qualified` hands the station back and, if it was the last one, completes
     the order;
   * `failed` leaves the station in maintenance and needs a new round;
   * reports to a superseded round are rejected 409 (`round_superseded`);
   * an accepted report replays verbatim on the same `report_id`; changed
     content under that id is rejected 409 (`report_id_conflict`).

Handing a station back removes only *that* station's maintenance hold. If
another waiting order also contains it, its routine dispatch stays paused and
that order can then apply to start. Query the order (`GET /api/work-orders/{id}`)
for each station's `returned`, `rounds` and report count; `GET
/api/work-orders/{id}/reports` lists the accepted trial reports;
`GET /api/work-orders?station_id=` finds the orders touching one station.

All of this is serialized in SQLite, so simultaneous starts cannot split a
group, a claim racing an order submission is either fully before or fully
after the hold, and restarting the service resumes the same order state.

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
| GET | `/api/stations/{s}/dispatch` | is routine dispatch paused by a work order? |
| POST | `/api/work-orders` | submit a maintenance work order |
| GET | `/api/work-orders?station_id=` | list work orders |
| GET | `/api/work-orders/{id}` | order with per-station hand-back state |
| POST | `/api/work-orders/{id}/start` | request the group start |
| POST | `/api/work-orders/{id}/cancel` | withdraw a waiting order |
| POST | `/api/work-orders/{id}/stations/{s}/rounds` | start a trial-run round |
| GET | `/api/work-orders/{id}/stations/{s}/rounds` | list rounds for a station |
| POST | `/api/work-orders/{id}/reports` | submit a trial result |
| GET | `/api/work-orders/{id}/reports?station_id=` | accepted trial reports |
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

## Maintenance handover demo

`demo/maintenance_handover_demo.py` starts a real uvicorn server on a temporary
database and walks a three-station group through the whole handover over HTTP:

1. `NORD-1` already has a routine lease out; `WO-11` is filed for
   `NORD-1 + ALP-2 + DUNE-3` and an overlapping `WO-12` for `NORD-1`, which
   pauses new routine claims everywhere.
2. A resubmission of the same id and set replays the original order; a new
   claim is refused by the hold.
3. A start request is refused while `NORD-1`'s lease is valid — no partial
   group grant.
4. The pre-start lease still reports normally; the whole group then starts.
5. `ALP-2` fails round 1, round 2 is started (round 1's late report is
   rejected), round 2 qualifies and `ALP-2` is handed back.
6. `NORD-1` and `DUNE-3` qualify in round 1; the order completes and an
   accepted trial report replays. `ALP-2` and `DUNE-3` resume routine dispatch,
   but `NORD-1` stays paused because the overlapping `WO-12` still holds it.
7. `WO-12` starts now that `WO-11` is completed; a third, waiting order is
   withdrawn instead.
8. Reopening the SQLite file shows the same order state persisted.

It deletes its own demo database first, so it is safe to re-run.

If `httpx` cannot find a CA bundle in a minimal container, run either demo with
`SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt` (or the system's bundle):
`httpx` builds an SSL context even for plain `http://127.0.0.1`.
