"""The rules that keep dispatch correct when requests arrive together.

These run on SQLite, one statement at a time, so they check the rules themselves: a claim
that loses moves on, a repeated resolve does nothing, the database refuses a double dispatch.
`test_postgres_races.py` runs the same code from many threads against PostgreSQL.
"""

from datetime import datetime, timedelta

import pytest
from sqlalchemy import text, update
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from app.models.models import (
    ONE_OPEN_INCIDENT_PER_UNIT,
    AgentDB,
    DispatchDB,
    IncidentDB,
    IncidentHistoryDB,
    create_tables,
)
from app.services import dispatch as dispatch_service
from app.services import quota, simulation
from tests.conftest import AUTH_HEADERS

HERE = {"lat": 40.78, "lon": -73.97}


def _unit(db, name: str, kind: str = "fire", **fields) -> AgentDB:
    values = {"lat": 40.78, "lon": -73.97, "fuel": 100.0, "stress": 0.0, **fields}
    unit = AgentDB(
        name=name, type=kind, icon="🚒", status="available", role="standard", **values
    )
    db.add(unit)
    db.commit()
    return unit


def _clear_units(db) -> None:
    db.query(AgentDB).delete()
    db.commit()


def _report(client, kind: str = "fire", text: str = "Smoke on 5th Ave") -> dict:
    resp = client.post(
        "/incidents",
        json={"type": kind, "location": HERE, "description": text},
        headers=AUTH_HEADERS,
    )
    assert resp.status_code == 200, resp.text
    [incident] = resp.json()
    return incident


def test_a_claim_that_loses_moves_to_the_next_best_unit(client, db, monkeypatch):
    _clear_units(db)
    near = _unit(db, "Engine Near")
    far = _unit(db, "Engine Far", lat=40.80)
    real_claim = dispatch_service._claim
    attempts: list[int] = []

    def claim_after_someone_else(db_, incident, choice, decision):
        if not attempts:  # another request takes the best unit between our read and our write
            db_.execute(
                update(AgentDB)
                .where(AgentDB.id == near.id)
                .values(status="busy", current_incident="999")
            )
        attempts.append(choice.unit_id)
        return real_claim(db_, incident, choice, decision)

    monkeypatch.setattr(dispatch_service, "_claim", claim_after_someone_else)
    incident = _report(client)

    assert attempts == [near.id, far.id]
    db.expire_all()
    assert db.get(IncidentDB, incident["id"]).assigned_agent_id == far.id
    assert (near.status, near.current_incident, near.total_responses) == ("busy", "999", 0)
    assert (far.status, far.current_incident, far.total_responses) == (
        "busy",
        str(incident["id"]),
        1,
    )


def test_reserve_units_are_born_busy_with_names_that_cannot_collide(client, db):
    _clear_units(db)
    incidents = [_report(client, text=f"fire {n}") for n in range(40)]

    reserves = db.query(AgentDB).filter(AgentDB.role == "reserve_unit").all()
    assert len(reserves) == 40
    assert {r.name for r in reserves} == {f"Reserve Fire {r.id}" for r in reserves}
    assert {r.current_incident for r in reserves} == {str(i["id"]) for i in incidents}
    assert all(r.status == "busy" and r.total_responses == 1 for r in reserves)
    assert all("RESERVE_ACTIVATION" in r.decision for r in reserves)
    assert db.query(DispatchDB).filter(DispatchDB.reason == "RESERVE_ACTIVATION").count() == 40


def test_resolving_twice_releases_and_credits_the_unit_once(client, db):
    _clear_units(db)
    unit = _unit(db, "Engine 1", stress=50.0)
    incident = _report(client)

    for _ in range(2):
        resp = client.put(f"/incidents/{incident['id']}/resolve", headers=AUTH_HEADERS)
        assert resp.status_code == 200 and resp.json()["status"] == "resolved"

    db.expire_all()
    assert (unit.status, unit.current_incident) == ("available", None)
    assert (unit.successful_responses, unit.stress) == (1, 30.0)
    done = db.query(IncidentHistoryDB).filter_by(event_type="mission_complete").all()
    assert [h.incident_id for h in done] == [incident["id"]]


def test_a_late_release_cannot_free_a_unit_that_was_sent_elsewhere(client, db):
    _clear_units(db)
    unit = _unit(db, "Engine 1")
    first = _report(client, text="first")
    client.put(f"/incidents/{first['id']}/resolve", headers=AUTH_HEADERS)
    second = _report(client, text="second")

    stale = db.get(IncidentDB, first["id"])
    assert dispatch_service.release_unit(db, stale, "late", completed=True) is None
    db.commit()

    db.expire_all()
    assert (unit.status, unit.current_incident) == ("busy", str(second["id"]))
    assert unit.successful_responses == 1


def test_the_database_refuses_a_second_open_incident_for_one_unit(db):
    now = datetime.now()

    def incident(status: str) -> IncidentDB:
        return IncidentDB(
            type="fire",
            description="x",
            status=status,
            lat=0,
            lon=0,
            assigned_agent_id=7,
            timestamp=now,
            created_at=now,
        )

    db.add_all([incident("resolved"), incident("resolved"), incident("active")])
    db.commit()  # any number of closed incidents, one open one
    db.add(incident("active"))
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()


def test_hourly_slots_run_out_and_come_back_with_the_next_hour(db):
    noon = datetime(2026, 12, 31, 12, 59, 59)
    assert [quota.take_slot(db, 2, noon) for _ in range(3)] == [True, True, False]
    assert quota.take_slot(db, 2, noon + timedelta(seconds=1)) is True
    assert quota.take_slot(db, 0, noon) is False


def test_the_simulation_advances_once_per_interval_however_often_it_is_asked(db):
    _clear_units(db)
    unit = _unit(db, "Engine 1")
    start = datetime(2026, 12, 31, 12, 0, 0)

    ran = [
        simulation.tick_if_due(db, 30, start + timedelta(seconds=s))
        for s in (0, 1, 10, 29, 31, 40, 62)
    ]

    assert ran == [True, False, False, False, True, False, True]
    db.expire_all()
    assert unit.fuel == pytest.approx(100.0 - 3 * 0.05)


def test_stats_report_the_mean_dispatch_distance(client, db):
    _clear_units(db)
    _unit(db, "Engine 1", lat=40.79)
    _unit(db, "Medic 1", kind="medical", lat=40.81)
    _report(client, "fire")
    _report(client, "medical")

    distances = [d.distance_km for d in db.query(DispatchDB).all()]
    assert len(distances) == 2 and all(d > 0.5 for d in distances)
    stats = client.get("/stats").json()
    assert stats["average_response_time"] == pytest.approx(sum(distances) / 2)


def test_manual_assignment_takes_turns_with_dispatch_and_resolve(client, db):
    _clear_units(db)
    now = datetime.now()
    waiting = IncidentDB(
        type="fire", description="x", status="active", lat=40.78, lon=-73.97,
        timestamp=now, created_at=now,
    )  # fmt: skip
    db.add(waiting)
    db.commit()

    none_free = client.post(f"/assign-agent?incident_id={waiting.id}")
    assert none_free.status_code == 404  # a manual assignment never activates a reserve

    medic = _unit(db, "Medic 1", kind="medical")
    assigned = client.post(f"/assign-agent?incident_id={waiting.id}").json()
    assert assigned["status"] == "assigned" and assigned["agent"]["id"] == medic.id
    again = client.post(f"/assign-agent?incident_id={waiting.id}").json()
    assert again == {"message": "Agent already assigned", "agent_id": medic.id}
    assert db.query(DispatchDB).count() == 1

    closed = IncidentDB(
        type="fire", description="y", status="resolved", lat=40.78, lon=-73.97,
        timestamp=now, created_at=now,
    )  # fmt: skip
    db.add(closed)
    db.commit()
    assert client.post(f"/assign-agent?incident_id={closed.id}").status_code == 409


def test_a_database_error_is_not_sent_to_the_caller(client, monkeypatch):
    def broken(*args, **kwargs):
        raise SQLAlchemyError("INSERT INTO agents (name) VALUES ('Reserve Police 782')")

    monkeypatch.setattr(dispatch_service, "open_incident", broken)
    resp = client.post(
        "/incidents",
        json={"type": "fire", "location": HERE, "description": "x"},
        headers=AUTH_HEADERS,
    )
    assert resp.status_code == 500
    assert resp.json() == {"detail": "Could not record the incident. Please try again."}


def test_startup_can_run_again_without_duplicating_the_seed_units(client, db):
    from app.main import _bootstrap_db

    assert _bootstrap_db() is True and _bootstrap_db() is True
    assert db.query(AgentDB).count() == 6


def test_an_older_database_gets_the_rule_and_its_doubly_dispatched_units_are_freed(db):
    """Startup on a database from before the unique index: repair first, then enforce."""
    conn = db.connection()
    conn.execute(text(f"DROP INDEX {ONE_OPEN_INCIDENT_PER_UNIT}"))
    working, lost, stale = _unit(db, "Engine 1"), _unit(db, "Engine 2"), _unit(db, "Engine 3")
    rows = [
        (10, "active", working.id),
        (11, "active", working.id),  # Engine 1 says it is working on this one
        (12, "active", working.id),
        (20, "active", lost.id),
        (21, "active", lost.id),  # Engine 2 points nowhere: its latest incident stays
        (30, "resolved", stale.id),
        (31, "active", stale.id),  # one open, one resolved: nothing to repair
        (40, "active", None),
    ]
    for incident_id, status, unit_id in rows:
        db.add(IncidentDB(id=incident_id, type="fire", status=status, assigned_agent_id=unit_id))
    working.current_incident = "11"
    stale.current_incident = "31"
    db.commit()

    assert create_tables(db.connection()) == 3
    db.commit()

    assigned = dict(db.query(IncidentDB.id, IncidentDB.assigned_agent_id).all())
    assert assigned == {
        10: None,
        11: working.id,
        12: None,
        20: None,
        21: lost.id,
        30: stale.id,
        31: stale.id,
        40: None,
    }
    db.add(IncidentDB(type="fire", status="active", assigned_agent_id=working.id))
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()
    assert create_tables(db.connection()) == 0  # nothing left to do the second time
