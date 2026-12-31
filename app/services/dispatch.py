"""Choosing a unit for an incident, and the state changes around it.

Requests arrive together, and the simulation tick runs beside them, so every change here is
written as a statement the database can refuse:

- A unit is claimed by locking its row with `SELECT ... FOR UPDATE SKIP LOCKED` while it is
  still `available`. Two requests that pick the same unit both try; one gets the lock and the
  unit, the other gets nothing back and moves to its next choice.
- A claim never waits for a row lock. Whatever else holds unit rows (the tick takes all of
  them, in id order) can wait for a claim, but a claim waits for nothing, so no two
  transactions can end up waiting on each other. An earlier version claimed with a
  conditional UPDATE and deadlocked against the tick: PostgreSQL keeps the row lock of an
  UPDATE whose condition fails on re-check, so a claim that lost one unit still held its
  lock while it waited for the next.
- An incident is resolved with `UPDATE ... WHERE status <> 'resolved'`, so a repeated or
  simultaneous resolve releases the unit and credits it once.
- Counters are incremented in SQL (`total_responses = total_responses + 1`), never read and
  written back.
"""

import math
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime

from loguru import logger
from sqlalchemy import case, select, update
from sqlalchemy.orm import Session

from app.core import metrics, telemetry
from app.events import outbox
from app.models.models import (
    AgentDB,
    DispatchDB,
    IncidentDB,
    IncidentHistoryDB,
    StatsDB,
)

INCIDENT_TYPE_MAP: dict[str, str] = {
    "fire": "fire",
    "medical": "medical",
    "crime": "police",
    "accident": "police",
    "theft": "police",
    "robbery": "police",
    "assault": "police",
    "emergency": "medical",
    "hazard": "fire",
    "other": "police",
}

AGENT_ICONS = {"fire": "🚒", "medical": "🚑", "police": "🚓"}
MINUTES_PER_KM = 2  # simulated travel time
# Free units can all be locked for a few milliseconds (by the tick, or by a claim that is about
# to fail elsewhere). Look again this many times before activating a reserve unit.
CLAIM_ROUNDS = 3
CLAIM_PAUSE_S = 0.01


def haversine(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    R = 6371
    φ1, φ2 = math.radians(lat1), math.radians(lat2)
    dφ = math.radians(lat2 - lat1)
    dλ = math.radians(lon2 - lon1)
    a = math.sin(dφ / 2) ** 2 + math.cos(φ1) * math.cos(φ2) * math.sin(dλ / 2) ** 2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


@dataclass(frozen=True)
class Candidate:
    unit_id: int
    name: str
    distance_km: float
    cost: float
    stressed: bool


def rank(incident: IncidentDB, units: list[AgentDB]) -> list[Candidate]:
    """Free units, best first: distance, with a penalty for crew stress and low fuel."""
    ranked = []
    for unit in units:
        distance = haversine(incident.lat, incident.lon, unit.lat, unit.lon)
        cost = distance + unit.stress * 0.05 + (100 - unit.fuel) * 0.05
        ranked.append(Candidate(unit.id, unit.name, distance, cost, unit.stress > 60))
    return sorted(ranked, key=lambda c: (c.cost, c.unit_id))


def _claim(db: Session, incident: IncidentDB, choice: Candidate, decision: str) -> bool:
    """Take the unit if it is free and nobody holds its row. Never waits."""
    held = db.execute(
        select(AgentDB.id)
        .where(AgentDB.id == choice.unit_id, AgentDB.status == "available")
        .with_for_update(skip_locked=True)
    ).scalar_one_or_none()
    if held is None:
        return False  # taken, or locked by someone who is about to take or update it
    db.execute(
        update(AgentDB)
        .where(AgentDB.id == choice.unit_id, AgentDB.status == "available")
        .values(
            status="busy",
            current_incident=str(incident.id),
            decision=decision,
            response_time=choice.distance_km * MINUTES_PER_KM,
            total_responses=AgentDB.total_responses + 1,
            updated_at=datetime.now(),
            status_message=f"Responding to Incident #{incident.id}",
        )
        .execution_options(synchronize_session=False)
    )
    db.expire(db.get(AgentDB, choice.unit_id))  # the session's copy still says "available"
    return True


def _activate_reserve(
    db: Session, incident: IncidentDB, unit_type: str, urgency: str
) -> Candidate:
    """A new unit near the incident, created already busy with it, so nobody else can take it."""
    lat = incident.lat + random.uniform(-0.01, 0.01)
    lon = incident.lon + random.uniform(-0.01, 0.01)
    distance = haversine(incident.lat, incident.lon, lat, lon)
    reserve = AgentDB(
        name=f"reserve-{uuid.uuid4().hex}",  # replaced below: the final name holds the row id
        type=unit_type,
        icon=AGENT_ICONS.get(unit_type, "🚨"),
        status="busy",
        current_incident=str(incident.id),
        lat=lat,
        lon=lon,
        fuel=100.0,
        stress=0.0,
        role="reserve_unit",
        response_time=distance * MINUTES_PER_KM,
        total_responses=1,
        status_message=f"Responding to Incident #{incident.id}",
    )
    db.add(reserve)
    db.flush()
    reserve.name = f"Reserve {unit_type.title()} {reserve.id}"
    reserve.decision = (
        f"Sector Deployment | {reserve.name} | PRIORITY:{urgency} | RESERVE_ACTIVATION"
    )
    return Candidate(reserve.id, reserve.name, distance, distance, False)


def dispatch(db: Session, incident: IncidentDB, *, manual: bool = False) -> Candidate | None:
    """Assign the best free unit to `incident`, inside the caller's transaction.

    Automatic dispatch takes a unit of the incident's type and activates a reserve unit when
    none can be claimed. A manual assignment may fall back to a unit of another type and
    returns None when every unit is taken.
    """
    with telemetry.span(
        "dispatch", incident_id=incident.id, incident_type=incident.type, manual=manual
    ) as span:
        chosen = _dispatch(db, incident, manual)
        if span is not None and chosen is not None:
            span.set_attribute("unit_id", chosen.unit_id)
            span.set_attribute("distance_km", round(chosen.distance_km, 3))
        return chosen


def _dispatch(db: Session, incident: IncidentDB, manual: bool) -> Candidate | None:
    unit_type = INCIDENT_TYPE_MAP.get(incident.type.lower(), "police")
    urgency = "HIGH" if incident.type in ("fire", "crime") else "MED"
    free = select(AgentDB).where(AgentDB.status == "available").execution_options(
        populate_existing=True
    )

    chosen: Candidate | None = None
    reason = "MANUAL" if manual else "OPTIMAL"
    for attempt in range(CLAIM_ROUNDS):
        pools = [db.scalars(free.where(AgentDB.type == unit_type)).all()]
        if manual:
            pools.append(db.scalars(free.where(AgentDB.type != unit_type)).all())
        choices = [c for pool in pools for c in rank(incident, list(pool))]
        for choice in choices:
            if manual:
                decision = f"Manual assignment to {incident.type}"
            else:
                reason = "STRESSED_ASSIGNMENT" if choice.stressed else "OPTIMAL"
                decision = f"Sector Deployment | {choice.name} | PRIORITY:{urgency} | {reason}"
            if _claim(db, incident, choice, decision):
                chosen = choice
                break
            metrics.CLAIMS_LOST.inc()
        if chosen is not None or not choices:
            break
        # Units looked free and every claim came back empty: their rows are locked right
        # now. Most are about to be free again (the tick) or gone (another claim).
        time.sleep(CLAIM_PAUSE_S * (attempt + 1))

    if chosen is None:
        if manual:
            return None
        logger.warning("No {t} units available — activating reserve", t=unit_type)
        chosen = _activate_reserve(db, incident, unit_type, urgency)
        reason = "RESERVE_ACTIVATION"

    incident.assigned_agent_id = chosen.unit_id
    db.add(
        DispatchDB(
            incident_id=incident.id,
            agent_id=chosen.unit_id,
            distance_km=chosen.distance_km,
            reason=reason,
        )
    )
    metrics.DISPATCHES.labels(reason).inc()
    outbox.emit(
        db,
        outbox.UNIT_DISPATCHED,
        incident.id,
        {"unit_id": chosen.unit_id, "distance_km": chosen.distance_km, "reason": reason},
    )
    if manual:
        event = "agent_assigned"
        told = f"Agent {chosen.name} manually assigned ({chosen.distance_km:.2f}km)"
    else:
        event = "agent_dispatched"
        told = (
            f"Sector Deployment | {chosen.name} | PRIORITY:{urgency} | {reason}"
            f" - Distance: {chosen.distance_km:.1f}km"
        )
    db.add(
        IncidentHistoryDB(
            incident_id=incident.id, agent_id=chosen.unit_id, event_type=event, description=told
        )
    )
    logger.info(
        "Agent {n} dispatched to incident {id} ({d:.1f}km)",
        n=chosen.name,
        id=incident.id,
        d=chosen.distance_km,
    )
    return chosen


def open_incident(
    db: Session, incident_type: str, description: str, lat: float, lon: float
) -> IncidentDB:
    """Record an incident and send a unit, as one transaction."""
    now = datetime.now()
    incident = IncidentDB(
        type=incident_type,
        description=description,
        status="active",
        lat=lat,
        lon=lon,
        timestamp=now,
        created_at=now,
    )
    db.add(incident)
    db.flush()
    # Before any unit is claimed: the event joins the epoch, and that lock comes first.
    outbox.emit(
        db, outbox.INCIDENT_REPORTED, incident.id, {"type": incident_type, "lat": lat, "lon": lon}
    )
    dispatch(db, incident)
    db.commit()
    db.refresh(incident)
    return incident


def release_unit(
    db: Session, incident: IncidentDB, decision: str, *, completed: bool
) -> AgentDB | None:
    """Free the unit that was working `incident`, if it still is. Inside the caller's transaction.

    The unit is matched on `current_incident`, so a late or repeated call cannot free a unit
    that has since been sent somewhere else.
    """
    if incident.assigned_agent_id is None:
        return None
    values: dict = {
        "status": "available",
        "current_incident": None,
        "decision": decision,
        "status_message": "Patrolling sector",
    }
    if completed:
        values["successful_responses"] = AgentDB.successful_responses + 1
        values["stress"] = case((AgentDB.stress > 20, AgentDB.stress - 20), else_=0.0)
    released = db.execute(
        update(AgentDB)
        .where(
            AgentDB.id == incident.assigned_agent_id,
            AgentDB.current_incident == str(incident.id),
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    if released.rowcount != 1:
        return None
    unit = db.get(AgentDB, incident.assigned_agent_id)
    if unit is not None:
        db.refresh(unit)
    return unit


def resolve_incident(db: Session, incident_id: int) -> IncidentDB | None:
    """Mark the incident resolved and free its unit. Safe to call twice or at the same moment:
    only the call that changes the status releases and credits the unit."""
    outbox.join_epoch(db)
    incident = db.get(IncidentDB, incident_id)
    if incident is None:
        return None
    won = db.execute(
        update(IncidentDB)
        .where(IncidentDB.id == incident_id, IncidentDB.status != "resolved")
        .values(status="resolved")
        .execution_options(synchronize_session=False)
    )
    if won.rowcount == 1:
        unit = release_unit(
            db, incident, "Mission Complete - Returning to Patrol", completed=True
        )
        outbox.emit(
            db,
            outbox.INCIDENT_RESOLVED,
            incident_id,
            {"how": "resolved", "unit_id": unit.id if unit is not None else None},
        )
        if unit is not None:
            db.add(
                IncidentHistoryDB(
                    incident_id=incident_id,
                    agent_id=unit.id,
                    event_type="mission_complete",
                    description=f"Incident resolved by {unit.name}. Safety score increased.",
                )
            )
    db.commit()
    db.refresh(incident)
    return incident


def seed_agents(db: Session) -> None:
    if db.query(AgentDB).count() > 0:
        return
    center_lat, center_lon = 40.7831, -73.9712
    agents_data = [
        ("Fire Engine 1", "fire", "🚒"),
        ("Fire Engine 2", "fire", "🚒"),
        ("Police Patrol 1", "police", "🚓"),
        ("Police Patrol 2", "police", "🚓"),
        ("Ambulance 1", "medical", "🚑"),
        ("Ambulance 2", "medical", "🚑"),
    ]
    for name, atype, icon in agents_data:
        if not db.query(AgentDB).filter(AgentDB.name == name).first():
            db.add(
                AgentDB(
                    name=name,
                    type=atype,
                    icon=icon,
                    status="available",
                    lat=center_lat + random.uniform(-0.02, 0.02),
                    lon=center_lon + random.uniform(-0.02, 0.02),
                )
            )
    db.commit()
    logger.info("Agents seeded")


def seed_stats(db: Session) -> None:
    if not db.query(StatsDB).first():
        db.add(StatsDB(total_incidents=0, active_incidents=0, resolved_incidents=0))
        db.commit()
        logger.info("Stats initialized")
