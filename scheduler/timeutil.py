"""Pure scheduling logic: local civil time -> UTC occurrences.

No database or HTTP here, so the tricky DST rules stay independently testable.

Semantics
---------
* A rule is expressed in station-local wall-clock time (weekdays + HH:MM) and
  carries an execution duration measured from the agreed **UTC** instant.
* A local date produces at most two occurrences: the first firing (slot 0) and
  the second firing of a repeated hour (slot 1).  They are ordered by UTC.
* A wall time inside a spring-forward gap produces no instant; the schedule is
  reported as *skipped*.
* The rule that governs a local date is the one with the latest effective
  local date among rules already effective on/before that date.  Ties on the
  effective date go to the most recently submitted rule.  The winning rule's
  weekday set then decides whether the date is scheduled at all, so changing
  the weekdays on a new rule removes the old weekdays (there is no fallback to
  an older rule).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Optional
from zoneinfo import ZoneInfo

UTC = timezone.utc


@dataclass(frozen=True)
class Rule:
    rule_id: int
    check_id: str
    station_id: str
    weekdays: tuple[int, ...]  # ISO: 1=Mon .. 7=Sun, sorted
    local_hour: int
    local_minute: int
    duration_minutes: int
    effective_local_date: date
    submitted_at: datetime  # aware UTC

    def applies_to_date(self, d: date) -> bool:
        return d >= self.effective_local_date and d.isoweekday() in self.weekdays

    def local_time(self) -> str:
        return f"{self.local_hour:02d}:{self.local_minute:02d}"


@dataclass(frozen=True)
class Occurrence:
    """One firing of a check.  ``skipped`` occurrences have no UTC instant."""

    local_date: date
    slot: int  # 0 = first/only, 1 = repeated hour
    utc_start: Optional[datetime]
    deadline: Optional[datetime]
    skipped: bool = False
    local_wall: Optional[datetime] = None  # naive wall clock, diagnostic

    @property
    def occurrence_no(self) -> int:
        return self.slot + 1


def resolve_local_wall_time(
    zone: ZoneInfo, d: date, hour: int, minute: int
) -> list[datetime]:
    """Return UTC instants for a local wall time, in chronological order.

    Zero results means the wall time does not exist (spring-forward gap), one
    result is the normal case, two results mean a repeated hour (fall-back).
    Round-tripping through the zone makes gap detection exact instead of
    relying on ``replace(fold=...)`` guesses.
    """

    naive = datetime(d.year, d.month, d.day, hour, minute)
    instants: list[datetime] = []
    for fold in (0, 1):
        aware = naive.replace(tzinfo=zone, fold=fold)
        utc_dt = aware.astimezone(UTC)
        if utc_dt.astimezone(zone).replace(tzinfo=None) != naive:
            continue  # non-existent local time
        if utc_dt not in instants:
            instants.append(utc_dt)
    instants.sort()
    return instants


def occurrences_for_rule(rule: Rule, zone: ZoneInfo, d: date) -> list[Occurrence]:
    """All occurrences (including a skipped marker) of one rule on one date."""

    if not rule.applies_to_date(d):
        return []
    wall = datetime(d.year, d.month, d.day, rule.local_hour, rule.local_minute)
    instants = resolve_local_wall_time(zone, d, rule.local_hour, rule.local_minute)
    if not instants:
        return [
            Occurrence(
                local_date=d,
                slot=0,
                utc_start=None,
                deadline=None,
                skipped=True,
                local_wall=wall,
            )
        ]
    return [
        Occurrence(
            local_date=d,
            slot=slot,
            utc_start=utc_dt,
            deadline=utc_dt + timedelta(minutes=rule.duration_minutes),
            skipped=False,
            local_wall=wall,
        )
        for slot, utc_dt in enumerate(instants)
    ]


def select_rule(rules: Iterable[Rule], d: date) -> Optional[Rule]:
    """Latest-effective rule effective on/before ``d``.

    Ties on ``effective_local_date`` go to the *last submitted* version, which
    is the largest ``rule_id``: inserts are serialized and ``rule_id`` is an
    autoincrement counter, so it stays correct even when the wall clock is
    moved backwards (as the demo clock is).
    """

    best: Optional[Rule] = None
    for rule in rules:
        if rule.effective_local_date > d:
            continue
        if best is None:
            best = rule
            continue
        key = (rule.effective_local_date, rule.rule_id)
        best_key = (best.effective_local_date, best.rule_id)
        if key > best_key:
            best = rule
    return best


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def date_range(start: date, end: date) -> Iterable[date]:
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def iso_utc(dt: Optional[datetime]) -> Optional[str]:
    """Canonical UTC timestamp: millisecond precision, trailing ``Z``."""

    if dt is None:
        return None
    dt = dt.astimezone(UTC)
    dt = dt.replace(microsecond=dt.microsecond - (dt.microsecond % 1000))
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")
