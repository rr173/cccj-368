"""HTTP contract tests exercising the FastAPI app end to end."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "_vendor_libs"))

from scheduler.api import create_app  # noqa: E402
from scheduler.clock import AdjustableClock  # noqa: E402
from scheduler.db import Database  # noqa: E402


@pytest.fixture()
def client(tmp_path):
    app = create_app(
        db_path=str(tmp_path / "api.sqlite3"),
        lease_seconds=120,
        clock=AdjustableClock(Database(str(tmp_path / "api.sqlite3"))),
    )
    with TestClient(app) as test_client:
        yield test_client


def station(client, tz="America/New_York"):
    r = client.post(
        "/api/stations",
        json={"station_id": "S1", "name": "Arctic", "timezone": tz},
    )
    assert r.status_code == 201, r.text


def rule(client, weekdays=(7,), hour=1, minute=30, duration=60, effective="2026-11-01"):
    return client.post(
        "/api/stations/S1/checks/TEMP/rules",
        json={
            "weekdays": list(weekdays),
            "local_hour": hour,
            "local_minute": minute,
            "duration_minutes": duration,
            "effective_local_date": effective,
        },
    )


def set_clock(client, iso):
    r = client.post("/api/clock", json={"now": iso})
    assert r.status_code == 200, r.text


def test_full_http_flow(client):
    station(client)
    assert client.post("/api/stations/S1/checks", json={"check_id": "TEMP", "name": "Thermo"}).status_code == 201
    assert rule(client).status_code == 201

    set_clock(client, "2026-11-01T05:30:00Z")
    ledger = client.get(
        "/api/stations/S1/ledger",
        params={"start_date": "2026-11-01", "end_date": "2026-11-01"},
    ).json()
    assert [e["occurrence_no"] for e in ledger["entries"]] == [1, 2]

    claim = client.post(
        "/api/stations/S1/claims",
        json={"request_id": "req-1", "executor_id": "dev-1"},
    )
    assert claim.status_code == 201
    payload = claim.json()["claim"]
    assert payload["lease_until"] == "2026-11-01T05:32:00.000Z"  # configured 120s

    report = client.post(
        f"/api/stations/S1/tasks/{payload['task_id']}/reports",
        json={
            "attempt_token": payload["attempt_token"],
            "report_id": "rep-1",
            "result": {"temperature_c": -4.2},
        },
    )
    assert report.status_code == 201
    body = report.json()
    assert body["status"] == "completed"

    # Re-sending the same accepted report replays it.
    replay = client.post(
        f"/api/stations/S1/tasks/{payload['task_id']}/reports",
        json={
            "attempt_token": payload["attempt_token"],
            "report_id": "rep-1",
            "result": {"temperature_c": -4.2},
        },
    )
    assert replay.status_code == 201
    assert replay.json()["replayed"] is True
    assert replay.json()["accepted_at"] == body["accepted_at"]

    # Changing the result under the same report id is rejected.
    changed = client.post(
        f"/api/stations/S1/tasks/{payload['task_id']}/reports",
        json={
            "attempt_token": payload["attempt_token"],
            "report_id": "rep-1",
            "result": {"temperature_c": 99},
        },
    )
    assert changed.status_code == 409
    assert changed.json()["error"]["code"] == "report_id_conflict"

    ledger = client.get(
        "/api/stations/S1/ledger",
        params={"start_date": "2026-11-01", "end_date": "2026-11-01"},
    ).json()
    first = ledger["entries"][0]
    assert first["status"] == "completed"
    assert first["accepted_report"]["report_id"] == "rep-1"
    assert first["accepted_report"]["result"] == {"temperature_c": -4.2}


def test_claim_request_conflict_and_empty_replay(client):
    station(client)
    client.post("/api/stations/S1/checks", json={"check_id": "TEMP", "name": "T"})
    rule(client)
    set_clock(client, "2026-11-01T04:00:00Z")
    empty = client.post("/api/stations/S1/claims", json={"request_id": "req-x"})
    assert empty.status_code == 201 and empty.json()["claim"] is None
    set_clock(client, "2026-11-01T05:30:00Z")
    replay = client.post("/api/stations/S1/claims", json={"request_id": "req-x"})
    assert replay.json()["replayed"] is True and replay.json()["claim"] is None
    conflict = client.post(
        "/api/stations/S1/claims",
        json={"request_id": "req-x", "executor_id": "someone-else"},
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "request_id_conflict"


def test_unknown_station_and_bad_timezone(client):
    assert client.get("/api/stations/NOPE/ledger", params={
        "start_date": "2026-11-01", "end_date": "2026-11-01"
    }).status_code == 404
    bad = client.post(
        "/api/stations",
        json={"station_id": "S2", "name": "X", "timezone": "Mars/Olympus"},
    )
    assert bad.status_code == 400
    assert bad.json()["error"]["code"] == "invalid_timezone"


def test_validation_errors_are_json(client):
    station(client)
    client.post("/api/stations/S1/checks", json={"check_id": "TEMP", "name": "T"})
    bad = rule(client, hour=24)
    assert bad.status_code == 422


def test_ledger_range_validation(client):
    station(client)
    bad = client.get(
        "/api/stations/S1/ledger",
        params={"start_date": "2026-11-05", "end_date": "2026-11-01"},
    )
    assert bad.status_code == 400
    assert bad.json()["error"]["code"] == "invalid_range"


def test_health_and_clock(client):
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["lease_seconds"] == 120
    set_clock(client, "2030-06-01T00:00:00Z")
    assert client.get("/api/clock").json()["now"].startswith("2030-06-01T00:00:00")


# ---------------------------------------------------------------------------
# Maintenance work orders over HTTP
# ---------------------------------------------------------------------------
def _fleet(client):
    for sid in ("S1", "S2"):
        r = client.post(
            "/api/stations",
            json={"station_id": sid, "name": sid, "timezone": "America/New_York"},
        )
        assert r.status_code == 201, r.text
        client.post(f"/api/stations/{sid}/checks", json={"check_id": "TEMP", "name": "T"})
        r = client.post(
            f"/api/stations/{sid}/checks/TEMP/rules",
            json={
                "weekdays": [7],
                "local_hour": 1,
                "local_minute": 30,
                "duration_minutes": 600,
                "effective_local_date": "2026-11-01",
            },
        )
        assert r.status_code == 201, r.text
    set_clock(client, "2026-11-01T05:30:00Z")


def test_work_order_http_lifecycle(client):
    _fleet(client)
    submit = client.post(
        "/api/work-orders",
        json={"work_order_id": "WO-HTTP", "stations": ["S2", "S1"], "description": "annual"},
    )
    assert submit.status_code == 201, submit.text
    assert submit.json()["status"] == "waiting"

    replay = client.post(
        "/api/work-orders", json={"work_order_id": "WO-HTTP", "stations": ["S1", "S2"]}
    )
    assert replay.status_code == 201
    assert replay.json()["replayed"] is True

    conflict = client.post(
        "/api/work-orders", json={"work_order_id": "WO-HTTP", "stations": ["S1"]}
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "work_order_conflict"

    # Routine dispatch is paused and says why.
    hold = client.get("/api/stations/S1/dispatch").json()
    assert hold["routine_dispatch_paused"] is True
    assert hold["work_order_id"] == "WO-HTTP"
    claim = client.post("/api/stations/S1/claims", json={"request_id": "c1"}).json()
    assert claim["claim"] is None
    assert claim["dispatch_hold"]["work_order_id"] == "WO-HTTP"

    # Start, then hand stations back one at a time.
    start = client.post("/api/work-orders/WO-HTTP/start").json()
    assert start["started"] is True

    rnd = client.post(
        "/api/work-orders/WO-HTTP/stations/S1/rounds", json={"round_id": "round-1"}
    )
    assert rnd.status_code == 201, rnd.text

    trial = client.post(
        "/api/work-orders/WO-HTTP/reports",
        json={
            "work_order_id": "WO-HTTP",
            "station_id": "S1",
            "round_id": "round-1",
            "report_id": "trial-1",
            "outcome": "qualified",
            "result": {"vibration": 0.1},
        },
    )
    assert trial.status_code == 201, trial.text
    assert trial.json()["returned"] is True
    assert trial.json()["work_order_status"] == "started"

    replay_trial = client.post(
        "/api/work-orders/WO-HTTP/reports",
        json={
            "work_order_id": "WO-HTTP",
            "station_id": "S1",
            "round_id": "round-1",
            "report_id": "trial-1",
            "outcome": "qualified",
            "result": {"vibration": 0.1},
        },
    )
    assert replay_trial.json()["replayed"] is True
    changed = client.post(
        "/api/work-orders/WO-HTTP/reports",
        json={
            "work_order_id": "WO-HTTP",
            "station_id": "S1",
            "round_id": "round-1",
            "report_id": "trial-1",
            "outcome": "failed",
            "result": {"vibration": 0.1},
        },
    )
    assert changed.status_code == 409
    assert changed.json()["error"]["code"] == "report_id_conflict"

    # S1 is back; S2 is still held.  S1's routine dispatch resumes.
    view = client.get("/api/work-orders/WO-HTTP").json()
    returned = {s["station_id"]: s["returned"] for s in view["stations_detail"]}
    assert returned == {"S1": True, "S2": False}
    assert client.get("/api/stations/S1/dispatch").json()["routine_dispatch_paused"] is False
    assert client.get("/api/stations/S2/dispatch").json()["routine_dispatch_paused"] is True

    client.post("/api/work-orders/WO-HTTP/stations/S2/rounds", json={"round_id": "round-2"})
    final = client.post(
        "/api/work-orders/WO-HTTP/reports",
        json={
            "work_order_id": "WO-HTTP",
            "station_id": "S2",
            "round_id": "round-2",
            "report_id": "trial-2",
            "outcome": "qualified",
        },
    ).json()
    assert final["work_order_status"] == "completed"

    reports = client.get("/api/work-orders/WO-HTTP/reports").json()["reports"]
    assert [r["report_id"] for r in reports] == ["trial-1", "trial-2"]
    orders = client.get("/api/work-orders", params={"station_id": "S2"}).json()["work_orders"]
    assert [o["work_order_id"] for o in orders] == ["WO-HTTP"]


def test_work_order_http_validation(client):
    _fleet(client)
    missing = client.post(
        "/api/work-orders", json={"work_order_id": "WO-X", "stations": []}
    )
    assert missing.status_code == 422
    unknown = client.post(
        "/api/work-orders", json={"work_order_id": "WO-X", "stations": ["NOPE"]}
    )
    assert unknown.status_code == 404
    assert unknown.json()["error"]["code"] == "unknown_station"
    not_started = client.post("/api/work-orders/UNKNOWN/start")
    assert not_started.status_code == 404
    client.post("/api/work-orders", json={"work_order_id": "WO-Y", "stations": ["S1"]})
    early = client.post(
        "/api/work-orders/WO-Y/stations/S1/rounds", json={"round_id": "r"}
    )
    assert early.status_code == 409
    assert early.json()["error"]["code"] == "work_order_not_started"
    bad_outcome = client.post(
        "/api/work-orders/WO-Y/reports",
        json={
            "work_order_id": "WO-Y",
            "station_id": "S1",
            "round_id": "r",
            "report_id": "p",
            "outcome": "maybe",
        },
    )
    assert bad_outcome.status_code == 400
    assert bad_outcome.json()["error"]["code"] == "invalid_outcome"


def test_work_order_round_listing_endpoint(client):
    _fleet(client)
    client.post("/api/work-orders", json={"work_order_id": "WO-R", "stations": ["S1"]})
    client.post("/api/work-orders/WO-R/start")
    client.post("/api/work-orders/WO-R/stations/S1/rounds", json={"round_id": "r1"})
    client.post(
        "/api/work-orders/WO-R/reports",
        json={
            "work_order_id": "WO-R",
            "station_id": "S1",
            "round_id": "r1",
            "report_id": "p1",
            "outcome": "failed",
            "result": {"noise_db": 91},
        },
    )
    rounds = client.get("/api/work-orders/WO-R/stations/S1/rounds").json()
    assert rounds["returned"] is False
    assert rounds["current_round"] is None
    assert [(r["round_no"], r["state"]) for r in rounds["rounds"]] == [(1, "failed")]

    missing = client.get("/api/work-orders/WO-R/stations/S2/rounds")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "station_not_in_order"


# ---------------------------------------------------------------------------
# Report delivery endpoints
# ---------------------------------------------------------------------------
def _adopt_due_report(client, report_id="rep-1"):
    set_clock(client, "2026-11-01T05:30:00Z")
    claim = client.post(
        "/api/stations/S1/claims", json={"request_id": f"req-{report_id}"}
    ).json()["claim"]
    assert claim is not None
    response = client.post(
        f"/api/stations/S1/tasks/{claim['task_id']}/reports",
        json={
            "attempt_token": claim["attempt_token"],
            "report_id": report_id,
            "result": {"ok": True},
        },
    )
    assert response.status_code == 201, response.text
    return claim


def test_delivery_http_contract(client):
    station(client)
    assert client.post("/api/stations/S1/checks", json={"check_id": "TEMP", "name": "T"}).status_code == 201
    assert rule(client).status_code == 201

    # Nothing to configure before delivery is enabled.
    assert client.get("/api/stations/S1/delivery").json()["delivery_enabled"] is False

    configured = client.post(
        "/api/stations/S1/delivery",
        json={"enabled": True, "desk_id": "DESK-A", "desk_url": "http://desk-a"},
    )
    assert configured.status_code == 200
    assert configured.json()["desk_id"] == "DESK-A"

    # Invalid desk URL and unknown stations are rejected.
    assert client.post(
        "/api/stations/S1/delivery", json={"desk_url": "ftp://nope"}
    ).status_code == 400
    assert client.post(
        "/api/stations/NOPE/delivery", json={"enabled": True}
    ).status_code == 404

    _adopt_due_report(client, "rep-1")
    notifications = client.get(
        "/api/stations/S1/delivery/notifications"
    ).json()["notifications"]
    assert len(notifications) == 1
    assert notifications[0]["category"] == "routine_self_check"
    assert notifications[0]["status"] == "pending"
    assert notifications[0]["payload"]["station_id"] == "S1"

    # Signed notifications are listed separately; the status filter is strict.
    assert client.get(
        "/api/stations/S1/delivery/notifications?status=signed"
    ).json()["notifications"] == []
    assert client.get(
        "/api/stations/S1/delivery/notifications?status=bogus"
    ).status_code == 422

    # The synchronous attempt runs the real HTTP delivery against the desk.
    attempt = client.post("/api/stations/S1/delivery/attempt").json()
    assert attempt["attempted"] is True
    # http://desk-a is not reachable in this test: the notification stays pending.
    assert attempt["result"]["status"] == "pending"

    handover = client.post(
        "/api/stations/S1/delivery/handover",
        json={"desk_id": "DESK-B", "desk_url": "http://desk-b"},
    )
    assert handover.status_code == 200
    body = handover.json()
    assert body["pending_reassigned"] == 1
    assert body["status"]["desk_id"] == "DESK-B"
    assert body["status"]["pending"][0]["assigned_desk"]["desk_id"] == "DESK-B"

    # Handover needs delivery to be enabled first.
    client.post("/api/stations", json={"station_id": "S2", "name": "S2", "timezone": "UTC"})
    missing = client.post(
        "/api/stations/S2/delivery/handover",
        json={"desk_id": "DESK-A", "desk_url": "http://a"},
    )
    assert missing.status_code == 409
    assert missing.json()["error"]["code"] == "delivery_not_enabled"
