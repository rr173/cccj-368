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

# re-runnable duty-desk delivery / handover demo (two local HTTP desks)
PYTHONPATH=$PWD/_vendor_libs:$PWD python demo/delivery_handover_demo.py

# re-runnable field replacement demo (recall -> swap -> trial -> dispatch)
PYTHONPATH=$PWD/_vendor_libs:$PWD python demo/field_replacement_demo.py

# a simulated duty desk on its own (answers notifications with {"ack": id})
PYTHONPATH=$PWD/_vendor_libs:$PWD python -m scheduler.desk --port 9100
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

## Sensor batches, provisioning and recalls

Stations swap physical sensors during maintenance.  The service keeps a
registry of every sensor **serial** and its **batch**, reserves stock for
planned swaps, records which serial sits in which station position, and
enforces supplier **recalls** per batch — all in the same SQLite database and
the same serial transaction order as claims and trial reports.

### Registry

`POST /api/sensors` with `{serial, batch_id}` registers a unit.  A serial
belongs to exactly one batch: re-registering the same serial and batch
replays, a different batch is rejected 409 (`serial_batch_conflict`).  Units
of one batch in stock are interchangeable.  `GET /api/sensors?batch_id=&status=`
lists the registry, `GET /api/sensors/{serial}` shows one unit (including
where it is installed), `GET /api/batches` shows per-batch stock, reservation
and recall counts.

### Provisioning a work order (备料)

`POST /api/work-orders/{id}/parts` with
`{request_id, items: [{station_id, position, batch_id}, ...]}` files one
application: it may add positions or change the planned batch of positions
across any stations of the order that have not been handed back, before or
after the group start.

* every **new** or **batch-changed** requirement immediately holds one unit
  of *in-stock quota* of its batch (a reservation) until the order installs a
  physical unit for it; re-requesting the current batch of a position whose
  reservation is still open is a no-op, and re-requesting it after the
  reservation was consumed re-provisions the position;
* the application is **atomic**: it is validated against usable stock
  (in-stock units minus quota already reserved, per batch) before anything
  moves, so either every listed position is satisfied or the previous plan
  and reservations stand untouched (`insufficient_stock`, 409);
* re-batching a position releases its old reservation in the same
  transaction; the `request_id` is idempotent (same content replays,
  different content conflicts 409);
* a work order **start** still needs the original checks *and* every planned
  position provisioned (`parts_not_provisioned` blocker); **cancelling** an
  order releases its reservations.

`GET /api/work-orders/{id}/parts` shows each planned position's batch,
reservation history and install progress (`awaiting_provisioning |
provisioned | installed`); the same summary rides in each station's
`stations_detail[].parts` of `GET /api/work-orders/{id}`.

### Installation (换装)

Once the order has started, `POST /api/work-orders/{id}/installations` with
`{request_id, station_id, position, serial}` swaps a physical unit in:

* the serial must be an in-stock, non-quarantined unit of the **planned**
  batch (`batch_mismatch`, `serial_quarantined`, `serial_already_installed`
  — one serial never sits in two places);
* the installation consumes the position's reservation; the removed unit
  returns to stock, or enters **quarantine** when its batch is recalled, and
  can never be installed again;
* the request id is idempotent: the same id and content replays the original
  result, the same id with different content is rejected 409
  (`request_id_conflict`).

`GET /api/stations/{s}/assembly` shows the serial currently in each position
(and which of them are recalled); `GET /api/stations/{s}/assembly/history`
lists every swap with its work order and old/new serials.

### Recalls

`POST /api/recalls` with `{batch_id, reason?}` recalls a batch, in one
transaction:

* in-stock units are quarantined, and units of the batch **arriving later**
  are quarantined at registration;
* unused reservations of the batch **lapse** (other batches keep theirs);
* installed units **stay in place**: they keep showing in the assembly, and
  `GET /api/recalls/{batch}/impact` lists the stations and positions still
  carrying the batch — even when the installing work order closed long ago.

While a station has a recalled unit in place, **new routine claims stop**
(`dispatch_hold.reason: "recalled_part_installed"`); leases already granted
still report, release or expire.  Swapping the last recalled unit out lifts
the recall hold; any work-order hold of its own continues unaffected.
Recalling is idempotent per batch and replays the frozen effect counts.

### Trial runs under parts logistics

A station may start a trial round only when **every position planned under
that order is installed** (`parts_not_installed`) and **no recalled unit sits
in place** (`recalled_part_installed`).  Stations that have assembly records
or provisioning under the order must start rounds **explicitly**
(`round_start_required`); stations with neither keep the original behaviour
where a report under a fresh round id opens the round.

After the round starts, any of these **invalidates** it
(`state: "invalidated"`, new reports rejected 409 `round_invalidated`): a
swap at the station, a change to this order's provisioning plan, or a recall
hitting a batch currently in place.  Accepted reports still replay verbatim
under their `report_id`, and only a *valid* round's `qualified` report hands
the station back.

All of it lives in SQLite under the same `BEGIN IMMEDIATE` serialization, so
concurrent provisioning crews, installations and recalls take effect in one
serial order, trial-report adoption and self-check dispatch agree with that
order, and a restart resumes the registry, reservations, assembly and recall
state exactly.

## Report delivery to duty desks

Observation stations are unmanned between shifts.  When one shift hands over,
the incoming duty desk must receive **every device report that the station has
not yet acknowledged** in the ledger.  This service delivers those reports over
HTTP and tracks who signed what.

### Enabling and configuring

Delivery is opt-in per station:

`POST /api/stations/{s}/delivery` with
`{enabled?, desk_id?, desk_url?}` (`PUT` is accepted too).  Omitting `enabled`
enables delivery when a `desk_url` is given.  The *cut-in point* is the moment
delivery is first enabled: from then on, every newly **accepted** report enters
the delivery outbox; anything already in the ledger stays there only and is
never back-filled (replaying an old accepted report later does not deliver it
either).  `enabled: false` turns delivery off; pending notifications stay in the
ledger until it is enabled again.

`GET /api/stations/{s}/delivery` returns the configuration plus the station's
`pending` and `signed` notifications, `handover_seq` and the last handover.
`GET /api/stations/{s}/delivery/notifications?status=pending|signed` lists just
the notifications.

### What gets delivered

Exactly two report categories, enqueued once per acceptance, in the *same*
SQLite transaction that accepts the report:

* `routine_self_check` — a routine self-check report (`/tasks/{id}/reports`);
* `maintenance_trial` — an accepted maintenance trial report
  (`/work-orders/{id}/reports`).

The two categories live in separate namespaces: a routine report and a trial
report may share a `report_id` and both are delivered separately.  A re-sent
accepted report replays and never enqueues a second notification; an
unaccepted report enqueues nothing.  Because the row is written with the
acceptance, a report in the ledger is always resumed for delivery after a
restart.

Every notification carries a stable `notification_id`, the category, station,
`report_id`, the adopted report content and its subject:

* routine: `check_id`, `task_id`, `occurrence_no`, `local_date`, `attempt_no`;
* trial: `work_order_id`, `round_id`, `round_no`, `outcome`.

`adopted_at` is the acceptance time from the service's clock.

### Delivery rules

* Strict per-station adoption order (`seq`): the oldest unsigned notification
  is the only one in flight.  The next one starts only after the previous is
  signed.
* A notification is **signed** only by an HTTP 2xx reply whose JSON echoes the
  exact `notification_id` (`{"ack": "<id>"}`; `{"notification_id": "<id>"}` is
  also accepted).  Timeouts, connection failures, non-2xx replies and wrong or
  missing ids leave it **pending**; it is retried with *the same*
  notification id after an exponential backoff, so the receiver can
  de-duplicate.  The simulated desk in `scheduler/desk.py` does exactly that.
* No desk configured (or delivery just enabled without an address): pending
  notifications wait; delivery resumes as soon as a desk is set.
* Deliveries run on per-station workers, so a slow or unavailable desk for one
  station never delays another station's delivery or the scheduling API's
  routine claiming/reporting.

### Handover

`POST /api/stations/{s}/delivery/handover` with `{desk_id, desk_url}` (delivery
must be enabled) hands the station to the incoming desk:

* unsigned notifications are re-assigned to it; signed ones stay with the desk
  that signed them;
* the station's `handover_seq` (epoch) and each pending notification's
  `assignment_seq` advance.  A request issued *before* the handover carries the
  old snapshot, so its reply can never sign for the incoming desk — even if the
  station is later handed back to the very same URL.  The same guard applies
  when the desk address is changed via `POST …/delivery`, and to replies that
  arrive for a notification other than the station's head.

Changing the desk address on a station with pending work re-assigns them as of
now and bumps their `assignment_seq`; nothing is re-assigned when only the id
or URL is genuinely unchanged.

Signing, handover and accepting a new report are separate `BEGIN IMMEDIATE`
transactions, so concurrent actions have a single serial order.  Every possible
order is explainable: a signature counts only if it was issued under the
assignment current at the moment it is applied; otherwise it is discarded and
the notification remains pending for the desk that owns it afterwards.

### Transport

`GET`/`POST`/`PUT` delivery endpoints control the outbox; `POST
/api/stations/{s}/delivery/notify` wakes it, and `POST
/api/stations/{s}/delivery/attempt` performs one synchronous delivery attempt
(handy for demos and for an operator inspecting a desk).  The outbox can also
be used directly from Python (`scheduler.delivery.DeliveryOutbox`); tests inject
a fake transport via `create_app(delivery_transport=...)`.  Environment:
`SCHEDULER_DELIVERY_INTERVAL` (poll seconds, default `0.5`) and
`SCHEDULER_DELIVERY_TIMEOUT` (per-request seconds, default `3.0`).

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
| GET/POST/PUT | `/api/stations/{s}/delivery` | delivery config + pending/signed notifications |
| POST | `/api/stations/{s}/delivery/handover` | hand unsigned notifications to a new desk |
| GET | `/api/stations/{s}/delivery/notifications?status=` | pending / signed notifications |
| POST | `/api/stations/{s}/delivery/notify` | wake the outbox |
| POST | `/api/stations/{s}/delivery/attempt` | attempt one delivery synchronously |
| POST | `/api/work-orders` | submit a maintenance work order |
| GET | `/api/work-orders?station_id=` | list work orders |
| GET | `/api/work-orders/{id}` | order with per-station hand-back state |
| POST | `/api/work-orders/{id}/start` | request the group start |
| POST | `/api/work-orders/{id}/cancel` | withdraw a waiting order |
| POST | `/api/work-orders/{id}/stations/{s}/rounds` | start a trial-run round |
| GET | `/api/work-orders/{id}/stations/{s}/rounds` | list rounds for a station |
| POST | `/api/work-orders/{id}/reports` | submit a trial result |
| GET | `/api/work-orders/{id}/reports?station_id=` | accepted trial reports |
| GET/POST | `/api/sensors` | register / list sensor serials and batches |
| GET | `/api/sensors/{serial}` | one sensor (batch, status, where installed) |
| GET | `/api/batches` | per-batch stock, reservation and recall counts |
| GET/POST | `/api/recalls` | list recalls / recall a batch |
| GET | `/api/recalls/{batch}/impact` | stations/positions still carrying the batch |
| GET/POST | `/api/work-orders/{id}/parts` | plan view / atomic provisioning application |
| GET/POST | `/api/work-orders/{id}/installations` | swaps under the order / install a serial |
| GET | `/api/stations/{s}/assembly` | serial currently in each position |
| GET | `/api/stations/{s}/assembly/history` | every swap: work order, old/new serial |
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

## Delivery handover demo

`demo/delivery_handover_demo.py` starts a real uvicorn server and two simulated
duty desks (plain local HTTP servers) on a temporary database:

1. Delivery is enabled for `NORD-1` only; a routine report adopted on `ALP-2`
   before any configuration is never delivered, and replaying it later still
   does not deliver it.
2. `NORD-1` adopts a routine report and a maintenance trial report under the
   same `report_id`; they become two notifications.  A replay enqueues nothing.
3. `DESK-A` fails to acknowledge, so notifications stay pending while `ALP-2`
   keeps claiming and reporting normally.
4. `DESK-A` signs the first notification; the second request is taken by the
   desk but its reply is lost (timeout), so the same notification id is retried
   and the simulated desk de-duplicates it.
5. The station is handed over while the second notification is unsigned: the
   signed one stays with `DESK-A`, the unsigned one moves to `DESK-B`.  A
   request issued to `DESK-A` before the handover is answered afterwards and
   cannot sign for `DESK-B`.
6. `DESK-B` signs the outstanding notification — delivery resumes.  The station
   is then handed back to `DESK-A`; a *new* report is delivered there, and a
   reply to a request issued before the hand-back (after B and back to A, same
   URL) is discarded while a fresh request signs normally.
7. The SQLite table is reopened to show every notification's final status,
   signing desk and epoch.

It deletes its own demo database first, so it is safe to re-run.  Its HTTP
client disables TLS verification for the plain-http desks, so it does not need
a CA bundle in a minimal container.

## Field replacement demo

`demo/field_replacement_demo.py` starts a real uvicorn server on a temporary
database and walks one station through a supplier recall over HTTP:

1. `NORD-1` runs its routine self-checks; the registry holds batches `TH-A`
   and `TH-B`.  `WO-1` provisions the `temp-probe` position, installs a
   `TH-A` unit, trials qualified and completes.
2. Weeks later the supplier recalls `TH-A`: in-stock units are quarantined,
   a late `TH-A` arrival registers straight into quarantine, and the
   **recall-impact query** lists `NORD-1`'s probe even though `WO-1` is long
   completed.  New routine claims stop (`recalled_part_installed`).
3. `WO-2` is filed; a three-position application against two in-stock `TH-B`
   units fails atomically, then `temp-probe → TH-B` provisions.  A trial
   round before the swap is refused (`parts_not_installed`).
4. The swap consumes the reservation and sends the recalled unit to
   quarantine; the install request replays idempotently and conflicts on
   changed content.  The recall hold lifts, `WO-2`'s own hold continues.
5. A re-provision plus a second swap invalidates the current round
   (`round_invalidated`); a fresh round qualifies and hands `NORD-1` back.
6. Routine self-checks dispatch again, and the reopened database shows the
   registry, reservations, assembly and recall persisted.

It deletes its own demo database first, so it is safe to re-run.

If `httpx` cannot find a CA bundle in a minimal container, run either of the
other demos with `SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt` (or the
system's bundle): `httpx` builds an SSL context even for plain
`http://127.0.0.1`.
