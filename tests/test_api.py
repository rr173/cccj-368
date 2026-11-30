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
