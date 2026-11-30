"""Shared fixtures: a controllable clock and an isolated scheduler."""

from __future__ import annotations

import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "_vendor_libs"))

from scheduler.db import Database  # noqa: E402
from scheduler.service import Scheduler, Settings  # noqa: E402


class ManualClock:
    """Advanceable wall clock for deterministic tests."""

    def __init__(self, start: datetime):
        self.current = start.astimezone(timezone.utc)

    def __call__(self) -> datetime:
        return self.current

    def set(self, value: datetime) -> None:
        self.current = value.astimezone(timezone.utc)

    def advance(self, **kwargs) -> None:
        self.current = self.current + timedelta(**kwargs)


@pytest.fixture()
def clock():
    return ManualClock(datetime(2026, 10, 31, 12, 0, tzinfo=timezone.utc))


@pytest.fixture()
def db_path(tmp_path):
    return str(tmp_path / "scheduler.sqlite3")


@pytest.fixture()
def make_scheduler(db_path, clock):
    def factory(lease_seconds: int = 300) -> tuple[Scheduler, Database]:
        database = Database(db_path)
        settings = Settings(lease_seconds=lease_seconds, clock=clock)
        return Scheduler(database, settings), database

    return factory


@pytest.fixture()
def sched(make_scheduler):
    scheduler, database = make_scheduler()
    yield scheduler
    database.close()
