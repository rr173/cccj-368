"""Sensor registry, work-order provisioning, installation and batch recalls.

The contract under test, in order:

* a serial is registered to exactly one batch; recalled-batch arrivals are
  quarantined on arrival;
* provisioning applications are atomic: every listed position is satisfiable
  or the previous plan and reservations stand; each new or re-batched
  requirement holds one unit of in-stock quota until installed;
* a work order starts only once its planned positions are provisioned, and
  cancelling it releases the reservations;
* after start, an installation consumes the position's reservation, swaps any
  qualified in-stock serial of the planned batch in, and files the old unit
  back to stock — or to quarantine when its batch is recalled;
* a recall quarantines stock, lapses unused reservations of the batch, keeps
  installed units in place, and pauses routine dispatch at stations still
  carrying it; existing leases still report, release or expire;
* trial rounds require every planned position installed and no recalled part
  in place; swaps, plan changes and in-place recalls invalidate the current
  round; accepted reports still replay;
* everything survives a restart.
"""

from __future__ import annotations

import threading
from datetime import date, datetime, timezone

import pytest

from scheduler.db import Database
from scheduler.service import Scheduler, Settings

UTC = timezone.utc


def at(y, mo, d, h, mi):
    return datetime(y, mo, d, h, mi, tzinfo=UTC)


@pytest.fixture()
def station(sched, clock):
    """One station with a due daily self-check, plus a stocked parts shelf."""

    sched.add_station("S1", "S1", "America/New_York")
    sched.add_check("S1", "TEMP", "Thermometer")
    sched.submit_rule("S1", "TEMP", [1, 2, 3, 4, 5, 6, 7], 1, 30, 600, date(2026, 11, 1))
    clock.set(at(2026, 11, 1, 5, 30))
    for serial in ("SN-A1", "SN-A2"):
        sched.register_sensor(serial, "TH-A")
    for serial in ("SN-B1", "SN-B2"):
        sched.register_sensor(serial, "TH-B")
    return sched


def code(excinfo) -> str:
    return getattr(excinfo.value, "code")


# ----------------------------------------------------------------------
# Registry
# ----------------------------------------------------------------------
def test_register_sensor_replays_and_conflicts_on_other_batch(station):
    first = station.register_sensor("SN-X1", "TH-C")
    assert first["replayed"] is False
    assert first["status"] == "in_stock"
    assert first["batch_recalled"] is False

    replay = station.register_sensor("SN-X1", "TH-C")
    assert replay["replayed"] is True
    assert replay["registered_at"] == first["registered_at"]

    with pytest.raises(Exception) as excinfo:
        station.register_sensor("SN-X1", "TH-D")
    assert code(excinfo) == "serial_batch_conflict"

    assert station.get_sensor("SN-X1")["batch_id"] == "TH-C"
    with pytest.raises(Exception) as excinfo:
        station.get_sensor("NOPE")
    assert code(excinfo) == "unknown_serial"


def test_recalled_batch_arrivals_are_quarantined(station):
    station.recall_batch("TH-C")
    arrived = station.register_sensor("SN-C1", "TH-C")
    assert arrived["status"] == "quarantined"
    assert arrived["batch_recalled"] is True


def test_batches_list_counts(station):
    station.submit_work_order("WO-1", ["S1"])
    station.provision_parts(
        "WO-1", "prov-1", [{"station_id": "S1", "position": "probe", "batch_id": "TH-A"}]
    )
    batches = {b["batch_id"]: b for b in station.list_batches()}
    assert batches["TH-A"]["in_stock"] == 2
    assert batches["TH-A"]["active_reservations"] == 1
    assert batches["TH-B"]["in_stock"] == 2
    assert batches["TH-B"]["recalled"] is False


# ----------------------------------------------------------------------
# Provisioning
# ----------------------------------------------------------------------
def test_provision_reserves_quota_and_is_atomic(station):
    station.submit_work_order("WO-1", ["S1"])
    # TH-B has two units in stock; asking for three positions must fail as a
    # whole and leave no plan or reservation behind.
    with pytest.raises(Exception) as excinfo:
        station.provision_parts(
            "WO-1",
            "prov-too-many",
            [
                {"station_id": "S1", "position": "p1", "batch_id": "TH-B"},
                {"station_id": "S1", "position": "p2", "batch_id": "TH-B"},
                {"station_id": "S1", "position": "p3", "batch_id": "TH-B"},
            ],
        )
    assert code(excinfo) == "insufficient_stock"
    assert excinfo.value.details["shortages"] == [
        {"batch_id": "TH-B", "available": 2, "required": 3}
    ]
    assert station.list_work_order_parts("WO-1") == []

    ok = station.provision_parts(
        "WO-1",
        "prov-1",
        [
            {"station_id": "S1", "position": "p1", "batch_id": "TH-B"},
            {"station_id": "S1", "position": "p2", "batch_id": "TH-B"},
        ],
    )
    assert ok["replayed"] is False
    assert [a["change"] for a in ok["applied"]] == ["created", "created"]
    parts = {p["position"]: p for p in station.list_work_order_parts("WO-1")}
    assert parts["p1"]["state"] == "provisioned"
    assert parts["p1"]["batch_id"] == "TH-B"

    # The whole shelf of TH-B is now reserved: one more position fails.
    with pytest.raises(Exception) as excinfo:
        station.provision_parts(
            "WO-1", "prov-2", [{"station_id": "S1", "position": "p3", "batch_id": "TH-B"}]
        )
    assert code(excinfo) == "insufficient_stock"


def test_provision_replays_and_conflicts(station):
    station.submit_work_order("WO-1", ["S1"])
    first = station.provision_parts(
        "WO-1", "prov-1", [{"station_id": "S1", "position": "p1", "batch_id": "TH-A"}]
    )
    replay = station.provision_parts(
        "WO-1", "prov-1", [{"station_id": "S1", "position": "p1", "batch_id": "TH-A"}]
    )
    assert replay["replayed"] is True
    assert replay["applied"] == first["applied"]

    with pytest.raises(Exception) as excinfo:
        station.provision_parts(
            "WO-1", "prov-1", [{"station_id": "S1", "position": "p1", "batch_id": "TH-B"}]
        )
    assert code(excinfo) == "request_id_conflict"


def test_rebatch_releases_old_quota_and_same_batch_is_noop(station):
    station.submit_work_order("WO-1", ["S1"])
    station.provision_parts(
        "WO-1", "prov-1", [{"station_id": "S1", "position": "p1", "batch_id": "TH-A"}]
    )
    # Same batch again while the reservation is active: no second quota.
    noop = station.provision_parts(
        "WO-1", "prov-2", [{"station_id": "S1", "position": "p1", "batch_id": "TH-A"}]
    )
    assert [a["change"] for a in noop["applied"]] == ["unchanged"]

    # Re-batch to TH-B: the TH-A quota is released, one TH-B quota is taken.
    changed = station.provision_parts(
        "WO-1", "prov-3", [{"station_id": "S1", "position": "p1", "batch_id": "TH-B"}]
    )
    assert [a["change"] for a in changed["applied"]] == ["batch_changed"]
    batches = {b["batch_id"]: b for b in station.list_batches()}
    assert batches["TH-A"]["active_reservations"] == 0
    assert batches["TH-B"]["active_reservations"] == 1
    part = station.list_work_order_parts("WO-1")[0]
    assert part["batch_id"] == "TH-B"
    assert [(r["batch_id"], r["state"]) for r in part["reservations"]] == [
        ("TH-A", "released"),
        ("TH-B", "active"),
    ]


def test_provision_requires_open_order_and_unreturned_station(station):
    with pytest.raises(Exception) as excinfo:
        station.provision_parts(
            "WO-X", "p1", [{"station_id": "S1", "position": "p", "batch_id": "TH-A"}]
        )
    assert code(excinfo) == "unknown_work_order"

    station.submit_work_order("WO-1", ["S1"])
    with pytest.raises(Exception) as excinfo:
        station.provision_parts(
            "WO-1", "p2", [{"station_id": "OTHER", "position": "p", "batch_id": "TH-A"}]
        )
    assert code(excinfo) == "station_not_in_order"

    # After hand-back the station refuses further provisioning.
    station.provision_parts(
        "WO-1", "p3", [{"station_id": "S1", "position": "p", "batch_id": "TH-A"}]
    )
    station.start_work_order("WO-1")
    station.install_part("WO-1", "i1", "S1", "p", "SN-A1")
    station.start_round("WO-1", "S1", "r1")
    station.report_trial("WO-1", "S1", "r1", "rep-1", "qualified", {})
    # S1 was the only station: the order completed with the hand-back.
    with pytest.raises(Exception) as excinfo:
        station.provision_parts(
            "WO-1", "p4", [{"station_id": "S1", "position": "p", "batch_id": "TH-A"}]
        )
    assert code(excinfo) == "work_order_completed"

    # A returned station of a still-running order refuses as well.
    station.add_station("S2", "S2", "America/New_York")
    station.submit_work_order("WO-2", ["S1", "S2"])
    station.start_work_order("WO-2")
    station.start_round("WO-2", "S2", "r2")
    station.report_trial("WO-2", "S2", "r2", "rep-2", "qualified", {})
    with pytest.raises(Exception) as excinfo:
        station.provision_parts(
            "WO-2", "p5", [{"station_id": "S2", "position": "p", "batch_id": "TH-A"}]
        )
    assert code(excinfo) == "station_returned"

    station.submit_work_order("WO-3", ["S1"])
    station.cancel_work_order("WO-3")
    with pytest.raises(Exception) as excinfo:
        station.provision_parts(
            "WO-3", "p6", [{"station_id": "S1", "position": "p", "batch_id": "TH-A"}]
        )
    assert code(excinfo) == "work_order_cancelled"


def test_start_blocked_until_positions_provisioned(station):
    station.submit_work_order("WO-1", ["S1"])
    station.provision_parts(
        "WO-1", "prov-1", [{"station_id": "S1", "position": "p1", "batch_id": "TH-A"}]
    )
    # The TH-A reservation lapses when TH-A is recalled: the position is no
    # longer provisioned and blocks the group start.
    station.recall_batch("TH-A")
    waiting = station.start_work_order("WO-1")
    assert waiting["started"] is False
    assert waiting["blockers"] == [
        {"station_id": "S1", "reason": "parts_not_provisioned", "positions": ["p1"]}
    ]
    # Re-provisioning with a healthy batch clears the blocker.
    station.provision_parts(
        "WO-1", "prov-2", [{"station_id": "S1", "position": "p1", "batch_id": "TH-B"}]
    )
    assert station.start_work_order("WO-1")["started"] is True


def test_cancel_releases_reservations(station):
    station.submit_work_order("WO-1", ["S1"])
    station.provision_parts(
        "WO-1", "prov-1", [{"station_id": "S1", "position": "p1", "batch_id": "TH-B"}]
    )
    station.cancel_work_order("WO-1")
    batches = {b["batch_id"]: b for b in station.list_batches()}
    assert batches["TH-B"]["active_reservations"] == 0
    part = station.list_work_order_parts("WO-1")[0]
    assert part["state"] == "awaiting_provisioning"
    # The freed quota is reservable by the next order.
    station.submit_work_order("WO-2", ["S1"])
    ok = station.provision_parts(
        "WO-2", "prov-2", [{"station_id": "S1", "position": "p1", "batch_id": "TH-B"}]
    )
    assert ok["applied"][0]["change"] == "created"


# ----------------------------------------------------------------------
# Installation
# ----------------------------------------------------------------------
def _started_order_with_plan(sched, batch="TH-A", position="probe"):
    sched.submit_work_order("WO-1", ["S1"])
    sched.provision_parts(
        "WO-1", "prov-1", [{"station_id": "S1", "position": position, "batch_id": batch}]
    )
    assert sched.start_work_order("WO-1")["started"] is True


def test_install_swaps_and_disposes_old_part(station):
    _started_order_with_plan(station)
    first = station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    assert first["replayed"] is False
    assert first["old_serial"] is None
    assert first["new_serial"] == "SN-A1"
    assert station.get_sensor("SN-A1")["status"] == "installed"
    assert station.get_sensor("SN-A1")["placement"] == {
        "station_id": "S1",
        "position": "probe",
    }
    part = station.list_work_order_parts("WO-1")[0]
    assert part["state"] == "installed"
    assert part["installed"]["serial"] == "SN-A1"

    # Re-provision (same batch, reservation consumed) and swap again: the old
    # unit returns to stock because its batch is healthy.
    station.provision_parts(
        "WO-1", "prov-2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-A"}]
    )
    second = station.install_part("WO-1", "i2", "S1", "probe", "SN-A2")
    assert second["old_serial"] == "SN-A1"
    assert second["old_serial_disposition"] == "returned_to_stock"
    assert station.get_sensor("SN-A1")["status"] == "in_stock"

    assembly = station.get_assembly("S1")
    assert [a["serial"] for a in assembly["assembly"]] == ["SN-A2"]
    history = station.list_installations("S1")
    assert [(h["work_order_id"], h["old_serial"], h["new_serial"]) for h in history] == [
        ("WO-1", None, "SN-A1"),
        ("WO-1", "SN-A1", "SN-A2"),
    ]


def test_install_quarantines_recalled_old_part(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    station.recall_batch("TH-A")
    # Re-batch the plan to TH-B and swap: the recalled unit goes to
    # quarantine, never back to stock.
    station.provision_parts(
        "WO-1", "prov-2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-B"}]
    )
    swapped = station.install_part("WO-1", "i2", "S1", "probe", "SN-B1")
    assert swapped["old_serial"] == "SN-A1"
    assert swapped["old_serial_disposition"] == "quarantined"
    assert station.get_sensor("SN-A1")["status"] == "quarantined"


def test_install_validation(station):
    _started_order_with_plan(station)
    with pytest.raises(Exception) as excinfo:  # unknown serial
        station.install_part("WO-1", "i1", "S1", "probe", "NOPE")
    assert code(excinfo) == "unknown_serial"
    with pytest.raises(Exception) as excinfo:  # wrong batch
        station.install_part("WO-1", "i2", "S1", "probe", "SN-B1")
    assert code(excinfo) == "batch_mismatch"
    with pytest.raises(Exception) as excinfo:  # unplanned position
        station.install_part("WO-1", "i3", "S1", "elsewhere", "SN-A1")
    assert code(excinfo) == "position_not_planned"

    # Quarantined serials can never be installed.
    station.recall_batch("TH-C")
    station.register_sensor("SN-C1", "TH-C")
    with pytest.raises(Exception) as excinfo:
        station.install_part("WO-1", "i4", "S1", "probe", "SN-C1")
    assert code(excinfo) == "batch_mismatch"  # C1 is not the planned batch

    # Not started yet orders refuse installations.
    station.submit_work_order("WO-2", ["S1"])
    station.provision_parts(
        "WO-2", "prov-w2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-A"}]
    )
    with pytest.raises(Exception) as excinfo:
        station.install_part("WO-2", "i5", "S1", "probe", "SN-A1")
    assert code(excinfo) == "work_order_not_started"


def test_install_consumes_the_reservation(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    # The reservation is spent: a second install needs re-provisioning first.
    with pytest.raises(Exception) as excinfo:
        station.install_part("WO-1", "i2", "S1", "probe", "SN-A2")
    assert code(excinfo) == "position_not_provisioned"


def test_install_replays_and_conflicts(station):
    _started_order_with_plan(station)
    first = station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    replay = station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    assert replay["replayed"] is True
    assert replay == {**first, "replayed": True}

    with pytest.raises(Exception) as excinfo:
        station.install_part("WO-1", "i1", "S1", "probe", "SN-A2")
    assert code(excinfo) == "request_id_conflict"


def test_serial_cannot_sit_in_two_places(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    # A second order planning the same batch cannot take the installed unit.
    station.submit_work_order("WO-2", ["S1"])
    station.provision_parts(
        "WO-2", "prov-2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-A"}]
    )
    # WO-2 cannot start while WO-1 holds S1; hand S1 back under WO-1 first.
    station.start_round("WO-1", "S1", "r1")
    station.report_trial("WO-1", "S1", "r1", "rep-1", "qualified", {})
    assert station.start_work_order("WO-2")["started"] is True
    with pytest.raises(Exception) as excinfo:
        station.install_part("WO-2", "i2", "S1", "probe", "SN-A1")
    assert code(excinfo) == "serial_already_installed"


# ----------------------------------------------------------------------
# Recall
# ----------------------------------------------------------------------
def test_recall_quarantines_stock_lapses_reservations_keeps_others(station):
    station.submit_work_order("WO-1", ["S1"])
    station.provision_parts(
        "WO-1",
        "prov-1",
        [
            {"station_id": "S1", "position": "p1", "batch_id": "TH-A"},
            {"station_id": "S1", "position": "p2", "batch_id": "TH-B"},
        ],
    )
    recalled = station.recall_batch("TH-A", "supplier bulletin")
    assert recalled["replayed"] is False
    assert recalled["quarantined_sensors"] == 2  # SN-A1, SN-A2
    assert recalled["lapsed_reservations"] == 1
    assert recalled["in_place"] == []

    parts = {p["position"]: p for p in station.list_work_order_parts("WO-1")}
    assert parts["p1"]["state"] == "awaiting_provisioning"  # lapsed
    assert parts["p1"]["batch_recalled"] is True
    assert parts["p2"]["state"] == "provisioned"  # other batch untouched

    # Recalling again replays the frozen effects.
    replay = station.recall_batch("TH-A")
    assert replay["replayed"] is True
    assert replay["quarantined_sensors"] == 2

    # Quarantined stock cannot be reserved or installed.
    with pytest.raises(Exception) as excinfo:
        station.provision_parts(
            "WO-1", "prov-2", [{"station_id": "S1", "position": "p1", "batch_id": "TH-A"}]
        )
    assert code(excinfo) == "insufficient_stock"


def test_recall_holds_dispatch_but_existing_lease_reports(station, clock):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    station.start_round("WO-1", "S1", "r1")
    station.report_trial("WO-1", "S1", "r1", "rep-0", "qualified", {})
    # WO-1 is completed; SN-A1 sits in place.  A routine lease goes out.
    lease = station.claim("S1", "r1")["claim"]
    assert lease is not None

    station.recall_batch("TH-A")
    hold = station.dispatch_hold("S1")
    assert hold["routine_dispatch_paused"] is True
    assert hold["reason"] == "recalled_part_installed"
    assert hold["work_order_id"] is None
    assert hold["recalled_parts"] == [
        {"position": "probe", "serial": "SN-A1", "batch_id": "TH-A"}
    ]

    # The lease granted before the recall still reports normally.
    done = station.report("S1", lease["task_id"], lease["attempt_token"], "rep-1", {"ok": 1})
    assert done["status"] == "completed"

    # New claims stay paused while the recalled unit sits in place.
    blocked = station.claim("S1", "r2")
    assert blocked["claim"] is None
    assert blocked["dispatch_hold"]["reason"] == "recalled_part_installed"

    # A work-order hold takes precedence when both apply.
    station.submit_work_order("WO-2", ["S1"])
    hold = station.dispatch_hold("S1")
    assert hold["reason"] == "work_order_waiting"
    assert hold["recalled_parts"] != []

    # Replacing the unit under WO-2 lifts the recall side; the order's own
    # hold continues until hand-back.
    station.provision_parts(
        "WO-2", "prov-2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-B"}]
    )
    station.start_work_order("WO-2")
    station.install_part("WO-2", "i2", "S1", "probe", "SN-B1")
    hold = station.dispatch_hold("S1")
    assert hold["routine_dispatch_paused"] is True
    assert hold["reason"] == "work_order_maintenance"
    assert hold["recalled_parts"] == []
    station.start_round("WO-2", "S1", "r2")
    station.report_trial("WO-2", "S1", "r2", "rep-2", "qualified", {})
    assert station.dispatch_hold("S1")["routine_dispatch_paused"] is False


def test_recall_alone_holds_dispatch(station, clock):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    station.start_round("WO-1", "S1", "r1")
    station.report_trial("WO-1", "S1", "r1", "rep-1", "qualified", {})
    assert station.dispatch_hold("S1")["routine_dispatch_paused"] is False

    station.recall_batch("TH-A")
    hold = station.dispatch_hold("S1")
    assert hold["routine_dispatch_paused"] is True
    assert hold["reason"] == "recalled_part_installed"
    assert hold["work_order_id"] is None
    blocked = station.claim("S1", "r2")
    assert blocked["claim"] is None
    assert blocked["dispatch_hold"]["reason"] == "recalled_part_installed"


def test_recall_impact_lists_station_with_closed_order(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    station.start_round("WO-1", "S1", "r1")
    station.report_trial("WO-1", "S1", "r1", "rep-1", "qualified", {})
    assert station.get_work_order("WO-1")["status"] == "completed"

    station.recall_batch("TH-A")
    impact = station.recall_impact("TH-A")
    assert impact["recalled"] is True
    assert impact["in_place"] == [
        {
            "station_id": "S1",
            "position": "probe",
            "serial": "SN-A1",
            "batch_id": "TH-A",
            "batch_recalled": True,
            "installed_at": impact["in_place"][0]["installed_at"],
            "work_order_id": "WO-1",
            "request_id": "i1",
            "work_order_status": "completed",
        }
    ]
    assert impact["sensors"]["quarantined"] == 1  # SN-A2
    assert impact["sensors"]["installed"] == 1  # SN-A1 still in place

    # Replacing the unit empties the impact list.
    station.submit_work_order("WO-2", ["S1"])
    station.provision_parts(
        "WO-2", "prov-2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-B"}]
    )
    station.start_work_order("WO-2")
    station.install_part("WO-2", "i2", "S1", "probe", "SN-B1")
    assert station.recall_impact("TH-A")["in_place"] == []
    assert station.recall_impact("TH-A")["sensors"]["quarantined"] == 2

    with pytest.raises(Exception) as excinfo:
        station.recall_impact("NOPE")
    assert code(excinfo) == "unknown_batch"


# ----------------------------------------------------------------------
# Trial-run gates and invalidation
# ----------------------------------------------------------------------
def test_trial_round_requires_installed_parts(station):
    _started_order_with_plan(station)
    with pytest.raises(Exception) as excinfo:
        station.start_round("WO-1", "S1", "r1")
    assert code(excinfo) == "parts_not_installed"

    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    started = station.start_round("WO-1", "S1", "r1")
    assert started["state"] == "active"


def test_trial_round_blocked_with_recalled_part_in_place(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    station.recall_batch("TH-A")
    with pytest.raises(Exception) as excinfo:
        station.start_round("WO-1", "S1", "r1")
    assert code(excinfo) == "recalled_part_installed"

    # Swapping in a healthy unit clears the gate.
    station.provision_parts(
        "WO-1", "prov-2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-B"}]
    )
    station.install_part("WO-1", "i2", "S1", "probe", "SN-B1")
    assert station.start_round("WO-1", "S1", "r1")["state"] == "active"


def test_round_invalidated_by_swap_plan_change_and_recall(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")

    # 1) A plan change kills the current round.
    station.start_round("WO-1", "S1", "r1")
    station.provision_parts(
        "WO-1", "prov-2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-A"}]
    )
    with pytest.raises(Exception) as excinfo:
        station.report_trial("WO-1", "S1", "r1", "rep-1", "qualified", {})
    assert code(excinfo) == "round_invalidated"

    # 2) A swap kills the current round.
    station.install_part("WO-1", "i2", "S1", "probe", "SN-A2")
    station.start_round("WO-1", "S1", "r2")
    station.provision_parts(
        "WO-1", "prov-3", [{"station_id": "S1", "position": "probe", "batch_id": "TH-B"}]
    )
    station.install_part("WO-1", "i3", "S1", "probe", "SN-B1")
    with pytest.raises(Exception) as excinfo:
        station.report_trial("WO-1", "S1", "r2", "rep-2", "qualified", {})
    assert code(excinfo) == "round_invalidated"

    # 3) A recall of an in-place batch kills the current round.
    station.start_round("WO-1", "S1", "r3")
    station.recall_batch("TH-B")
    with pytest.raises(Exception) as excinfo:
        station.report_trial("WO-1", "S1", "r3", "rep-3", "qualified", {})
    assert code(excinfo) == "round_invalidated"

    rounds = station.get_work_order("WO-1")["stations_detail"][0]["rounds"]
    assert [r["state"] for r in rounds] == ["invalidated", "invalidated", "invalidated"]


def test_implicit_round_open_requires_no_parts_and_no_assembly(station):
    # A station with provisioning must start rounds explicitly.
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    with pytest.raises(Exception) as excinfo:
        station.report_trial("WO-1", "S1", "fresh-round", "rep-1", "failed", {})
    assert code(excinfo) == "round_start_required"

    # A station with neither plan nor assembly keeps the original shortcut.
    station.add_station("S2", "S2", "America/New_York")
    station.submit_work_order("WO-2", ["S2"])
    station.start_work_order("WO-2")
    opened = station.report_trial("WO-2", "S2", "fresh-round", "rep-2", "qualified", {})
    assert opened["round_no"] == 1
    assert opened["returned"] is True


def test_accepted_report_replays_after_round_invalidated(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    station.start_round("WO-1", "S1", "r1")
    accepted = station.report_trial("WO-1", "S1", "r1", "rep-1", "failed", {"why": "x"})
    assert accepted["station_state"] == "failed_awaiting_new_round"

    # Whatever happens later, the accepted report replays verbatim.
    station.provision_parts(
        "WO-1", "prov-2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-B"}]
    )
    replay = station.report_trial("WO-1", "S1", "r1", "rep-1", "failed", {"why": "x"})
    assert replay["replayed"] is True
    assert replay["accepted_at"] == accepted["accepted_at"]
    with pytest.raises(Exception) as excinfo:
        station.report_trial("WO-1", "S1", "r1", "rep-1", "qualified", {})
    assert code(excinfo) == "report_id_conflict"


def test_only_valid_round_qualified_report_hands_back(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    station.start_round("WO-1", "S1", "r1")
    # Swap invalidates r1; a qualified report to r1 must not hand back.
    station.provision_parts(
        "WO-1", "prov-2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-A"}]
    )
    station.install_part("WO-1", "i2", "S1", "probe", "SN-A2")
    with pytest.raises(Exception) as excinfo:
        station.report_trial("WO-1", "S1", "r1", "rep-1", "qualified", {})
    assert code(excinfo) == "round_invalidated"
    assert station.get_work_order("WO-1")["stations_detail"][0]["returned"] is False

    station.start_round("WO-1", "S1", "r2")
    done = station.report_trial("WO-1", "S1", "r2", "rep-2", "qualified", {})
    assert done["returned"] is True
    assert done["work_order_status"] == "completed"


# ----------------------------------------------------------------------
# Restart / concurrency
# ----------------------------------------------------------------------
def test_restart_preserves_registry_assembly_reservations_and_recall(
    make_scheduler, clock
):
    first, db1 = make_scheduler()
    first.add_station("S1", "S1", "America/New_York")
    clock.set(at(2026, 11, 1, 5, 30))
    first.register_sensor("SN-A1", "TH-A")
    first.register_sensor("SN-B1", "TH-B")
    first.submit_work_order("WO-1", ["S1"])
    first.provision_parts(
        "WO-1", "prov-1", [{"station_id": "S1", "position": "probe", "batch_id": "TH-A"}]
    )
    first.start_work_order("WO-1")
    first.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    first.recall_batch("TH-A")
    db1.close()

    second, db2 = make_scheduler()
    try:
        assert second.get_sensor("SN-A1")["status"] == "installed"
        assert second.get_sensor("SN-A1")["batch_recalled"] is True
        assert second.get_assembly("S1")["assembly"][0]["serial"] == "SN-A1"
        assert second.dispatch_hold("S1")["recalled_parts"] != []
        assert second.recall_impact("TH-A")["in_place"][0]["station_id"] == "S1"
        # The spent reservation is still booked as used.
        part = second.list_work_order_parts("WO-1")[0]
        assert part["state"] == "installed"
        assert part["reservations"][0]["state"] == "used"
        # Idempotency ledgers survived too.
        replay = second.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
        assert replay["replayed"] is True
    finally:
        db2.close()


def test_concurrent_provisioning_serializes(db_path):
    """Two crews race for the last unit of stock; exactly one wins."""

    clock = lambda: datetime(2026, 11, 1, 9, 0, tzinfo=UTC)  # noqa: E731
    database = Database(db_path)
    scheduler = Scheduler(database, Settings(clock=clock))
    scheduler.add_station("S1", "S1", "America/New_York")
    scheduler.register_sensor("SN-1", "TH-A")
    scheduler.submit_work_order("WO-1", ["S1"])

    barrier = threading.Barrier(2)
    outcomes: list = []
    lock = threading.Lock()

    def worker(tag: str) -> None:
        local = Scheduler(Database(db_path), Settings(clock=clock))
        barrier.wait()
        try:
            local.provision_parts(
                "WO-1",
                f"prov-{tag}",
                [{"station_id": "S1", "position": f"p-{tag}", "batch_id": "TH-A"}],
            )
            result = "ok"
        except Exception as exc:  # noqa: BLE001 - asserted below
            result = getattr(exc, "code", type(exc).__name__)
        with lock:
            outcomes.append(result)

    threads = [threading.Thread(target=worker, args=(t,)) for t in ("a", "b")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(outcomes) == ["insufficient_stock", "ok"]
    database.close()


def test_concurrent_install_of_one_serial_happens_once(db_path):
    """Two crews install the same serial at once; exactly one swap lands."""

    clock = lambda: datetime(2026, 11, 1, 9, 0, tzinfo=UTC)  # noqa: E731
    database = Database(db_path)
    scheduler = Scheduler(database, Settings(clock=clock))
    scheduler.add_station("S1", "S1", "America/New_York")
    scheduler.register_sensor("SN-1", "TH-A")
    scheduler.register_sensor("SN-2", "TH-A")
    scheduler.submit_work_order("WO-1", ["S1"])
    scheduler.provision_parts(
        "WO-1",
        "prov-1",
        [
            {"station_id": "S1", "position": "p1", "batch_id": "TH-A"},
            {"station_id": "S1", "position": "p2", "batch_id": "TH-A"},
        ],
    )
    scheduler.start_work_order("WO-1")

    barrier = threading.Barrier(2)
    outcomes: list = []
    lock = threading.Lock()

    def worker(tag: str) -> None:
        local = Scheduler(Database(db_path), Settings(clock=clock))
        barrier.wait()
        try:
            local.install_part("WO-1", f"inst-{tag}", "S1", f"p{tag}", "SN-1")
            result = "ok"
        except Exception as exc:  # noqa: BLE001 - asserted below
            result = getattr(exc, "code", type(exc).__name__)
        with lock:
            outcomes.append(result)

    threads = [threading.Thread(target=worker, args=(t,)) for t in ("1", "2")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(outcomes) == ["ok", "serial_already_installed"]
    assembly = Scheduler(Database(db_path), Settings(clock=clock)).get_assembly("S1")
    assert len(assembly["assembly"]) == 1
    database.close()


def test_batch_swap_between_positions_needs_no_extra_stock(station):
    """A->B and B->A in one application is a net-zero quota change."""

    station.submit_work_order("WO-1", ["S1"])
    station.provision_parts(
        "WO-1",
        "prov-1",
        [
            {"station_id": "S1", "position": "p1", "batch_id": "TH-A"},
            {"station_id": "S1", "position": "p2", "batch_id": "TH-B"},
        ],
    )
    swapped = station.provision_parts(
        "WO-1",
        "prov-2",
        [
            {"station_id": "S1", "position": "p1", "batch_id": "TH-B"},
            {"station_id": "S1", "position": "p2", "batch_id": "TH-A"},
        ],
    )
    assert [a["change"] for a in swapped["applied"]] == ["batch_changed", "batch_changed"]
    parts = {p["position"]: p for p in station.list_work_order_parts("WO-1")}
    assert parts["p1"]["batch_id"] == "TH-B"
    assert parts["p2"]["batch_id"] == "TH-A"


def test_recall_of_batch_not_in_place_keeps_round_alive(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    station.start_round("WO-1", "S1", "r1")
    # TH-B is stocked but nothing of it is installed at S1: the recall lapses
    # nothing here and the active round survives.
    station.recall_batch("TH-B")
    done = station.report_trial("WO-1", "S1", "r1", "rep-1", "qualified", {})
    assert done["returned"] is True


def test_plan_change_in_waiting_order_keeps_started_orders_round(station):
    _started_order_with_plan(station)
    station.install_part("WO-1", "i1", "S1", "probe", "SN-A1")
    station.start_round("WO-1", "S1", "r1")
    # A later, still-waiting order provisions the same station: the plan
    # change is scoped to that order and must not kill WO-1's active round.
    station.submit_work_order("WO-2", ["S1"])
    station.provision_parts(
        "WO-2", "prov-w2", [{"station_id": "S1", "position": "probe", "batch_id": "TH-B"}]
    )
    done = station.report_trial("WO-1", "S1", "r1", "rep-1", "qualified", {})
    assert done["returned"] is True
    # WO-2 kept its own reservation and can start once WO-1 completed.
    assert station.start_work_order("WO-2")["started"] is True
