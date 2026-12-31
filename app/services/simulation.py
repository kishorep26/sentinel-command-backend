"""The world simulation: units patrol, burn fuel, tire and recover; stale incidents close.

A tick runs beside live requests, on every worker and every serverless instance, so:

- `tick_if_due` moves a shared clock row forward with a conditional UPDATE. Whoever moves it
  runs the tick; everyone else skips. The simulation keeps one speed however many processes
  or visitors there are.
- The tick locks the unit rows it changes (`SELECT ... FOR UPDATE`, in id order). A dispatch
  that wants one of them waits a few milliseconds and then sees the row as the tick left it,
  so a tick can never write "patrolling" over a unit that was just sent out, or retire a
  reserve unit in the moment it is claimed.
"""

import random
from datetime import datetime, timedelta

from loguru import logger
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core import metrics
from app.core.config import settings
from app.events import outbox
from app.models.models import AgentDB, IncidentDB, SimClockDB
from app.services.dispatch import release_unit

_CLOCK_ID = 1


def tick_if_due(db: Session, interval_seconds: float, now: datetime | None = None) -> bool:
    """Run one tick unless another process ran one within `interval_seconds`."""
    now = now or datetime.now()
    due = now - timedelta(seconds=interval_seconds)
    moved = db.execute(
        update(SimClockDB)
        .where(SimClockDB.id == _CLOCK_ID, SimClockDB.last_tick_at <= due)
        .values(last_tick_at=now)
        .execution_options(synchronize_session=False)
    )
    if moved.rowcount != 1:
        if db.get(SimClockDB, _CLOCK_ID) is not None:
            db.rollback()
            metrics.TICKS.labels("no").inc()
            return False  # someone else ticked recently
        try:  # first tick ever: create the clock; a simultaneous creator wins or loses here
            db.add(SimClockDB(id=_CLOCK_ID, last_tick_at=now))
            db.commit()
        except IntegrityError:
            db.rollback()
            metrics.TICKS.labels("no").inc()
            return False
    else:
        db.commit()
    with metrics.TICK_DURATION.time():
        tick(db)
    metrics.TICKS.labels("yes").inc()
    return True


def tick(db: Session) -> None:
    """Advance the world simulation by one step."""
    _auto_resolve_stale(db)
    _update_agents(db)
    db.commit()


def _auto_resolve_stale(db: Session) -> None:
    cutoff = datetime.now() - timedelta(hours=settings.auto_resolve_hours)
    stale_ids = [
        incident_id
        for (incident_id,) in db.query(IncidentDB.id)
        .filter(IncidentDB.status != "resolved", IncidentDB.timestamp < cutoff)
        .all()
    ]
    db.commit()
    closed = 0
    for incident_id in stale_ids:
        # One incident and its unit per transaction: nothing is held while waiting for the next.
        outbox.join_epoch(db)
        won = db.execute(
            update(IncidentDB)
            .where(IncidentDB.id == incident_id, IncidentDB.status != "resolved")
            .values(status="resolved")
            .execution_options(synchronize_session=False)
        )
        incident = db.get(IncidentDB, incident_id)
        if won.rowcount == 1 and incident is not None:
            unit = release_unit(db, incident, "Auto-resolved (stale)", completed=False)
            outbox.emit(
                db,
                outbox.INCIDENT_RESOLVED,
                incident_id,
                {"how": "stale", "unit_id": unit.id if unit is not None else None},
            )
            closed += 1
        db.commit()
    if closed:
        logger.info("Auto-resolved {n} stale incidents", n=closed)


def _update_agents(db: Session) -> None:
    agents = (
        db.query(AgentDB).order_by(AgentDB.id).with_for_update().populate_existing().all()
    )
    for agent in agents:
        if (
            agent.role == "reserve_unit"
            and agent.status == "available"
            and random.random() < 0.2
        ):
            db.delete(agent)
            continue

        if agent.status == "available":
            agent.stress = max(0.0, agent.stress - 0.5)
            agent.fuel = max(0.0, agent.fuel - 0.05)
            agent.status_message = "Patrolling sector"
            if agent.fuel < 20.0:
                agent.status = "refueling"
                agent.status_message = "Low fuel - Returning to base"
            else:
                agent.lat += random.uniform(-0.0005, 0.0005)
                agent.lon += random.uniform(-0.0005, 0.0005)

        elif agent.status == "busy":
            agent.stress = min(100.0, agent.stress + 0.8)
            agent.fuel = max(0.0, agent.fuel - 0.2)
            agent.status_message = f"Responding to Incident #{agent.current_incident}"

        elif agent.status == "refueling":
            agent.fuel = min(100.0, agent.fuel + 5.0)
            agent.stress = max(0.0, agent.stress - 2.0)
            agent.status_message = "Refueling at station"
            if agent.fuel >= 99.0:
                agent.status = "available"
