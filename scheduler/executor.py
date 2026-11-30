"""A simulated station executor (no real devices).

It talks to the service over HTTP exactly like a field worker program would:
claim one self-check, "run" it for a moment, then report a result.  It can be
told to drop off the network mid-lease to exercise reclaim.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any, Optional

import httpx


@dataclass
class ClaimedTask:
    task_id: int
    attempt_token: str
    attempt_no: int
    check_id: str
    local_date: str
    occurrence_no: int
    agreed_utc_time: str
    deadline_utc: str
    lease_until: str


class Executor:
    def __init__(self, base_url: str, station_id: str, executor_id: str):
        self.client = httpx.Client(base_url=base_url, timeout=10.0)
        self.station_id = station_id
        self.executor_id = executor_id

    def claim(self, request_id: Optional[str] = None) -> Optional[ClaimedTask]:
        request_id = request_id or f"claim-{uuid.uuid4().hex}"
        response = self.client.post(
            f"/api/stations/{self.station_id}/claims",
            json={"request_id": request_id, "executor_id": self.executor_id},
        )
        response.raise_for_status()
        claim = response.json()["claim"]
        if claim is None:
            return None
        return ClaimedTask(
            task_id=claim["task_id"],
            attempt_token=claim["attempt_token"],
            attempt_no=claim["attempt_no"],
            check_id=claim["check_id"],
            local_date=claim["local_date"],
            occurrence_no=claim["occurrence_no"],
            agreed_utc_time=claim["agreed_utc_time"],
            deadline_utc=claim["deadline_utc"],
            lease_until=claim["lease_until"],
        )

    def report(
        self,
        task: ClaimedTask,
        result: dict[str, Any],
        report_id: Optional[str] = None,
    ) -> dict:
        report_id = report_id or f"report-{uuid.uuid4().hex}"
        response = self.client.post(
            f"/api/stations/{self.station_id}/tasks/{task.task_id}/reports",
            json={
                "attempt_token": task.attempt_token,
                "report_id": report_id,
                "result": result,
            },
        )
        response.raise_for_status()
        return response.json()

    def close(self) -> None:
        self.client.close()
