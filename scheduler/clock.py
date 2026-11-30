"""A persisted, adjustable UTC clock.

Production uses ``base_clock`` = system time with a zero offset.  The demo may
shift time through the admin API so DST transitions can be exercised without
waiting for the real season.  The offset is stored in SQLite (``meta``) so a
restart resumes at the simulated instant and leases keep their meaning.
"""

from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

from .db import Database, to_us

UTC = timezone.utc
OFFSET_KEY = "clock_offset_us"
FROZEN_KEY = "clock_frozen_us"  # NULL/absent = running; value = frozen instant


class AdjustableClock:
    def __init__(self, database: Database, base_clock: Optional[Callable[[], datetime]] = None):
        self.db = database
        self.base_clock = base_clock or (lambda: datetime.now(UTC))
        self._lock = threading.Lock()
        self._offset_us, self._frozen_us = self._load()

    def _load(self) -> tuple[int, Optional[int]]:
        with self.db.read() as conn:
            offset_row = conn.execute(
                "SELECT value FROM meta WHERE key = ?", (OFFSET_KEY,)
            ).fetchone()
            frozen_row = conn.execute(
                "SELECT value FROM meta WHERE key = ?", (FROZEN_KEY,)
            ).fetchone()
        offset = int(offset_row["value"]) if offset_row else 0
        frozen = int(frozen_row["value"]) if frozen_row else None
        return offset, frozen

    def __call__(self) -> datetime:
        if self._frozen_us is not None:
            return datetime.fromtimestamp(self._frozen_us / 1_000_000, tz=UTC)
        base = self.base_clock()
        if base.tzinfo is None:
            base = base.replace(tzinfo=UTC)
        return base.astimezone(UTC) + timedelta(microseconds=self._offset_us)

    @property
    def offset_us(self) -> int:
        return self._offset_us

    @property
    def frozen(self) -> bool:
        return self._frozen_us is not None

    def set_now(self, target: datetime, freeze: bool = False) -> datetime:
        """Shift the simulated clock so it reads ``target`` right now.

        With ``freeze`` the clock stops and always returns ``target`` until it
        is set again — handy for demos that must not drift.
        """

        base = self.base_clock()
        if base.tzinfo is None:
            base = base.replace(tzinfo=UTC)
        offset = to_us(target) - to_us(base)
        frozen_value = to_us(target) if freeze else None
        with self._lock:
            with self.db.write() as conn:
                conn.execute(
                    "INSERT INTO meta (key, value) VALUES (?, ?)"
                    " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (OFFSET_KEY, str(offset)),
                )
                if frozen_value is None:
                    conn.execute("DELETE FROM meta WHERE key = ?", (FROZEN_KEY,))
                else:
                    conn.execute(
                        "INSERT INTO meta (key, value) VALUES (?, ?)"
                        " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        (FROZEN_KEY, str(frozen_value)),
                    )
            self._offset_us = offset
            self._frozen_us = frozen_value
        return self()

    def advance(self, seconds: float) -> datetime:
        current = self()
        return self.set_now(current + timedelta(seconds=seconds), freeze=False)

    def reset(self) -> datetime:
        return self.set_now(self.base_clock())
