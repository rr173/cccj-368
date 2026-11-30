"""FastAPI application: HTTP configuration, claiming, reporting, ledger.

Endpoint summary
----------------
GET  /health
GET  /api/stations                              list stations
POST /api/stations                              register a station {station_id, name, timezone}
POST /api/stations/{station}/checks             register a check {check_id, name}
GET  /api/stations/{station}/checks             list checks
POST /api/stations/{station}/checks/{check}/rules   submit a new rule version
GET  /api/stations/{station}/rules              list rule versions
GET  /api/stations/{station}/ledger?start_date=&end_date=&check_id=
POST /api/stations/{station}/claims             claim one due self-check
POST /api/stations/{station}/tasks/{task_id}/reports   report completion
POST /api/stations/{station}/tasks/{task_id}/releases  hand a lease back early
GET  /api/stations/{station}/tasks/{task_id}    inspect one task
GET  /api/stations/{station}/dispatch           is routine dispatch paused by a work order?
POST /api/work-orders                           submit a maintenance work order
GET  /api/work-orders?station_id=               list work orders
GET  /api/work-orders/{id}                      order with per-station hand-back state
POST /api/work-orders/{id}/start                request the group start
POST /api/work-orders/{id}/cancel               withdraw a waiting order
POST /api/work-orders/{id}/stations/{s}/rounds  start a trial-run round
GET  /api/work-orders/{id}/stations/{s}/rounds  list rounds for a station
POST /api/work-orders/{id}/reports              submit a trial-run result
GET  /api/work-orders/{id}/reports?station_id=  accepted trial reports
GET  /api/clock                                 simulated clock
POST /api/clock                                 set/advance simulated clock (demo)
"""

from __future__ import annotations

import os
from datetime import date, datetime
from typing import Any, Optional

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .clock import AdjustableClock
from .db import Database
from .service import ApiError, Scheduler, Settings


# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------
class StationIn(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=200)
    timezone: str = Field(min_length=1, max_length=64)


class CheckIn(BaseModel):
    check_id: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=200)


class RuleIn(BaseModel):
    weekdays: list[int]
    local_hour: int = Field(ge=0, le=23)
    local_minute: int = Field(ge=0, le=59)
    duration_minutes: int = Field(gt=0)
    effective_local_date: date


class ClaimIn(BaseModel):
    request_id: str = Field(min_length=1, max_length=128)
    executor_id: Optional[str] = Field(default=None, max_length=128)


class ReportIn(BaseModel):
    attempt_token: str = Field(min_length=1)
    report_id: str = Field(min_length=1, max_length=128)
    result: Any


class ReleaseIn(BaseModel):
    attempt_token: str = Field(min_length=1)


class WorkOrderIn(BaseModel):
    work_order_id: str = Field(min_length=1, max_length=128)
    stations: list[str] = Field(min_length=1)
    description: Optional[str] = Field(default=None, max_length=500)


class RoundIn(BaseModel):
    round_id: Optional[str] = Field(default=None, max_length=128)


class TrialReportIn(BaseModel):
    work_order_id: str = Field(min_length=1, max_length=128)
    station_id: str = Field(min_length=1, max_length=64)
    round_id: str = Field(min_length=1, max_length=128)
    report_id: str = Field(min_length=1, max_length=128)
    outcome: str = Field(min_length=1)
    result: Any = None


class ClockIn(BaseModel):
    now: Optional[str] = None
    advance_seconds: Optional[float] = None
    freeze: bool = True


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------
def create_app(
    db_path: Optional[str] = None,
    lease_seconds: Optional[int] = None,
    clock: Optional[AdjustableClock] = None,
) -> FastAPI:
    db_path = db_path or os.environ.get("SCHEDULER_DB", "scheduler.sqlite3")
    lease_seconds = lease_seconds or int(os.environ.get("SCHEDULER_LEASE_SECONDS", "300"))
    database = Database(db_path)
    adjustable = clock or AdjustableClock(database)
    scheduler = Scheduler(database, Settings(lease_seconds=lease_seconds, clock=adjustable))

    app = FastAPI(title="Station Self-Check Scheduler", version="1.0.0")
    app.state.database = database
    app.state.scheduler = scheduler
    app.state.clock = adjustable

    @app.exception_handler(ApiError)
    async def _api_error(_: Request, exc: ApiError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=exc.body())

    @app.exception_handler(ValueError)
    async def _value_error(_: Request, exc: ValueError) -> JSONResponse:
        return JSONResponse(
            status_code=400,
            content={"error": {"code": "invalid_request", "message": str(exc)}},
        )

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "now": scheduler.now().isoformat(), "lease_seconds": lease_seconds}

    # -- stations / checks ---------------------------------------------------
    @app.get("/api/stations")
    def list_stations() -> dict:
        return {"stations": scheduler.list_stations()}

    @app.post("/api/stations", status_code=201)
    def create_station(body: StationIn) -> dict:
        return scheduler.add_station(body.station_id, body.name, body.timezone)

    @app.get("/api/stations/{station_id}/checks")
    def list_checks(station_id: str) -> dict:
        return {"checks": scheduler.list_checks(station_id)}

    @app.post("/api/stations/{station_id}/checks", status_code=201)
    def create_check(station_id: str, body: CheckIn) -> dict:
        return scheduler.add_check(station_id, body.check_id, body.name)

    # -- rules ---------------------------------------------------------------
    @app.get("/api/stations/{station_id}/rules")
    def list_rules(station_id: str, check_id: Optional[str] = Query(default=None)) -> dict:
        return {"rules": scheduler.list_rules(station_id, check_id)}

    @app.post("/api/stations/{station_id}/checks/{check_id}/rules", status_code=201)
    def submit_rule(station_id: str, check_id: str, body: RuleIn) -> dict:
        return scheduler.submit_rule(
            station_id=station_id,
            check_id=check_id,
            weekdays=body.weekdays,
            local_hour=body.local_hour,
            local_minute=body.local_minute,
            duration_minutes=body.duration_minutes,
            effective_local_date=body.effective_local_date,
        )

    # -- ledger --------------------------------------------------------------
    @app.get("/api/stations/{station_id}/ledger")
    def ledger(
        station_id: str,
        start_date: date = Query(...),
        end_date: date = Query(...),
        check_id: Optional[str] = Query(default=None),
    ) -> dict:
        return scheduler.ledger(station_id, start_date, end_date, check_id)

    # Alias with an explicit name for the same table.
    @app.get("/api/stations/{station_id}/execution-table", include_in_schema=False)
    def execution_table(
        station_id: str,
        start_date: date = Query(...),
        end_date: date = Query(...),
        check_id: Optional[str] = Query(default=None),
    ) -> dict:
        return scheduler.ledger(station_id, start_date, end_date, check_id)

    # -- executor ------------------------------------------------------------
    @app.post("/api/stations/{station_id}/claims", status_code=201)
    def claim(station_id: str, body: ClaimIn) -> dict:
        # The lease length is service configuration only; executors cannot ask
        # for a longer or shorter one.
        return scheduler.claim(
            station_id=station_id,
            request_id=body.request_id,
            executor_id=body.executor_id,
        )

    @app.get("/api/stations/{station_id}/tasks/{task_id}")
    def get_task(station_id: str, task_id: int) -> dict:
        return scheduler.get_task(station_id, task_id)

    @app.post("/api/stations/{station_id}/tasks/{task_id}/reports", status_code=201)
    def report(station_id: str, task_id: int, body: ReportIn) -> dict:
        return scheduler.report(
            station_id=station_id,
            task_id=task_id,
            attempt_token=body.attempt_token,
            report_id=body.report_id,
            result=body.result,
        )

    @app.post("/api/stations/{station_id}/tasks/{task_id}/releases", status_code=201)
    def release(station_id: str, task_id: int, body: ReleaseIn) -> dict:
        return scheduler.release(station_id, task_id, body.attempt_token)

    # -- maintenance work orders ---------------------------------------------
    @app.post("/api/work-orders", status_code=201)
    def submit_work_order(body: WorkOrderIn) -> dict:
        return scheduler.submit_work_order(
            body.work_order_id, body.stations, body.description
        )

    @app.get("/api/work-orders")
    def list_work_orders(station_id: Optional[str] = Query(default=None)) -> dict:
        return {"work_orders": scheduler.list_work_orders(station_id)}

    @app.get("/api/work-orders/{work_order_id}")
    def get_work_order(work_order_id: str) -> dict:
        return scheduler.get_work_order(work_order_id)

    @app.post("/api/work-orders/{work_order_id}/start")
    def start_work_order(work_order_id: str) -> dict:
        return scheduler.start_work_order(work_order_id)

    @app.post("/api/work-orders/{work_order_id}/cancel")
    def cancel_work_order(work_order_id: str) -> dict:
        return scheduler.cancel_work_order(work_order_id)

    @app.post("/api/work-orders/{work_order_id}/stations/{station_id}/rounds", status_code=201)
    def start_round(work_order_id: str, station_id: str, body: RoundIn) -> dict:
        return scheduler.start_round(work_order_id, station_id, body.round_id)

    @app.get("/api/work-orders/{work_order_id}/stations/{station_id}/rounds")
    def list_rounds(work_order_id: str, station_id: str) -> dict:
        order = scheduler.get_work_order(work_order_id)
        station = next(
            (s for s in order["stations_detail"] if s["station_id"] == station_id), None
        )
        if station is None:
            raise ApiError(
                404,
                "station_not_in_order",
                f"station {station_id!r} is not part of work order {work_order_id!r}",
            )
        return {
            "work_order_id": work_order_id,
            "station_id": station_id,
            "returned": station["returned"],
            "current_round": station["current_round"],
            "rounds": station["rounds"],
        }

    @app.post("/api/work-orders/{work_order_id}/reports", status_code=201)
    def report_trial(work_order_id: str, body: TrialReportIn) -> dict:
        if body.work_order_id != work_order_id:
            raise ApiError(
                409,
                "work_order_mismatch",
                "work_order_id in the body does not match the path",
            )
        return scheduler.report_trial(
            work_order_id,
            body.station_id,
            body.round_id,
            body.report_id,
            body.outcome,
            body.result,
        )

    @app.get("/api/work-orders/{work_order_id}/reports")
    def list_trial_reports(
        work_order_id: str, station_id: Optional[str] = Query(default=None)
    ) -> dict:
        return {
            "work_order_id": work_order_id,
            "reports": scheduler.list_trial_reports(work_order_id, station_id),
        }

    @app.get("/api/stations/{station_id}/dispatch")
    def station_dispatch(station_id: str) -> dict:
        return scheduler.dispatch_hold(station_id)

    # -- simulated clock (demo / test aid) -----------------------------------
    @app.get("/api/clock")
    def get_clock() -> dict:
        return {"now": scheduler.now().isoformat(), "offset_us": adjustable.offset_us}

    @app.post("/api/clock")
    def set_clock(body: ClockIn) -> dict:
        if body.now is not None and body.advance_seconds is not None:
            raise ApiError(400, "invalid_clock", "provide either now or advance_seconds")
        if body.now is not None:
            parsed = datetime.fromisoformat(body.now.replace("Z", "+00:00"))
            result = adjustable.set_now(parsed, freeze=body.freeze)
        elif body.advance_seconds is not None:
            result = adjustable.advance(body.advance_seconds)
        else:
            result = adjustable()
        return {"now": result.isoformat(), "offset_us": adjustable.offset_us}

    return app
