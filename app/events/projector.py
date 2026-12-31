"""Turning the event stream into `incident_facts`, and checking it against the source tables.

`apply` is the whole contract. It can be given the same event twice, or events in any order,
and the row it leaves behind is the same: each event type fills only its own columns, and
there is at most one event of each type per incident. So nothing upstream has to promise
exactly-once delivery or ordering.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.orm import Session

from app.events import outbox
from app.models.models import (
    DispatchDB,
    EventEpochDB,
    IncidentDB,
    IncidentFactDB,
    OutboxDB,
)


class MalformedEvent(ValueError):
    """The event can never be applied, however often it is retried."""


@dataclass(frozen=True)
class Event:
    id: int
    epoch: int
    key: str
    type: str
    occurred_at: datetime  # UTC, no tzinfo
    data: dict[str, Any]
    traceparent: str | None = None  # the span this event continues, when tracing is on

    @classmethod
    def from_outbox(cls, row: OutboxDB) -> "Event":
        return cls(
            row.id,
            row.epoch,
            row.key,
            row.type,
            row.created_at,
            dict(row.payload),
            row.traceparent,
        )

    def to_wire(self) -> dict[str, Any]:
        wire = {
            "id": self.id,
            "epoch": self.epoch,
            "key": self.key,
            "type": self.type,
            "occurred_at": self.occurred_at.isoformat() + "Z",
            "data": self.data,
        }
        if self.traceparent:
            wire["traceparent"] = self.traceparent
        return wire

    @classmethod
    def from_wire(cls, body: Any) -> "Event":
        try:
            occurred_at = datetime.fromisoformat(body["occurred_at"].removesuffix("Z"))
            if not isinstance(body["data"], dict):
                raise TypeError("data must be an object")
            return cls(
                int(body["id"]),
                int(body["epoch"]),
                str(body["key"]),
                str(body["type"]),
                occurred_at,
                body["data"],
                body.get("traceparent") if isinstance(body.get("traceparent"), str) else None,
            )
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise MalformedEvent(f"not an event: {exc!r}") from exc


def _columns(event: Event) -> dict[str, Any]:
    data = event.data
    try:
        if not isinstance(data["incident_id"], int) or isinstance(data["incident_id"], bool):
            raise TypeError("incident_id must be an integer")
        if event.type == outbox.INCIDENT_REPORTED:
            return {"type": str(data["type"]), "reported_at": event.occurred_at}
        if event.type == outbox.UNIT_DISPATCHED:
            return {
                "unit_id": int(data["unit_id"]),
                "distance_km": float(data["distance_km"]),
                "reason": str(data["reason"]),
                "dispatched_at": event.occurred_at,
            }
        if event.type == outbox.INCIDENT_RESOLVED:
            return {"resolved_at": event.occurred_at, "resolved_how": str(data["how"])}
    except (KeyError, TypeError, ValueError) as exc:
        raise MalformedEvent(f"{event.type} #{event.id}: {exc!r}") from exc
    raise MalformedEvent(f"unknown event type {event.type!r} (#{event.id})")


def apply(db: Session, event: Event) -> None:
    """Fold one event into `incident_facts`, inside the caller's transaction."""
    if event.type == outbox.SYSTEM_RESET:
        db.execute(delete(IncidentFactDB).where(IncidentFactDB.epoch < event.epoch))
        return
    columns = _columns(event)
    insert = postgresql.insert if db.get_bind().dialect.name == "postgresql" else sqlite.insert
    statement = insert(IncidentFactDB).values(
        epoch=event.epoch,
        incident_id=event.data["incident_id"],
        projected_at=outbox.utcnow(),
        **columns,
    )
    # A row that exists keeps what other events wrote; this event only sets its own columns.
    db.execute(
        statement.on_conflict_do_update(
            index_elements=[IncidentFactDB.epoch, IncidentFactDB.incident_id], set_=columns
        )
    )


def prune_old_epochs(db: Session) -> int:
    """Delete facts about data that has since been reset. Returns how many."""
    current = db.execute(select(EventEpochDB.epoch).where(EventEpochDB.id == 1)).scalar_one()
    return db.execute(delete(IncidentFactDB).where(IncidentFactDB.epoch < current)).rowcount


def current_facts(db: Session):
    """A SELECT over the facts of the data the tables hold now."""
    epoch = select(EventEpochDB.epoch).where(EventEpochDB.id == 1).scalar_subquery()
    return select(IncidentFactDB).where(IncidentFactDB.epoch == epoch)


def differences(db: Session) -> dict[str, list[int]]:
    """Compare the projection with the tables the requests wrote. Empty lists mean equal.

    Only meaningful once the outbox is drained and the projector has caught up. Incidents
    that were written while events were off have no events and show up as `missing`.
    """
    facts = {f.incident_id: f for f in db.scalars(current_facts(db))}
    sent = {d.incident_id: d for d in db.scalars(select(DispatchDB))}
    incidents = {i.id: i for i in db.scalars(select(IncidentDB))}
    wrong: dict[str, list[int]] = {
        "missing": sorted(incidents.keys() - facts.keys()),
        "unknown": sorted(facts.keys() - incidents.keys()),
        "type": [],
        "dispatch": [],
        "resolved": [],
    }
    for incident_id in incidents.keys() & facts.keys():
        incident, fact, dispatch = incidents[incident_id], facts[incident_id], sent.get(incident_id)
        if fact.type != incident.type:
            wrong["type"].append(incident_id)
        told = (fact.unit_id, fact.reason, round(fact.distance_km or 0.0, 6))
        if dispatch is None:
            if fact.unit_id is not None:
                wrong["dispatch"].append(incident_id)
        elif told != (dispatch.agent_id, dispatch.reason, round(dispatch.distance_km, 6)):
            wrong["dispatch"].append(incident_id)
        if (fact.resolved_at is not None) != (incident.status == "resolved"):
            wrong["resolved"].append(incident_id)
    return {name: sorted(ids) for name, ids in wrong.items()}
