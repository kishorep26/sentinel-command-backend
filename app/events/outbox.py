"""Writing events in the same transaction as the change they describe."""

from datetime import UTC, datetime

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.core import metrics, telemetry
from app.core.config import settings
from app.models.models import EventEpochDB, OutboxDB

INCIDENT_REPORTED = "incident.reported"
UNIT_DISPATCHED = "unit.dispatched"
INCIDENT_RESOLVED = "incident.resolved"
SYSTEM_RESET = "system.reset"
WAKE_CHANNEL = "sentinel_outbox"  # the relay LISTENs here; NOTIFY is delivered on commit


def utcnow() -> datetime:
    """UTC without tzinfo, which is what the event tables store."""
    return datetime.now(UTC).replace(tzinfo=None)


def join_epoch(db: Session) -> int | None:
    """Read the current epoch and hold it until this transaction ends. None when events are off.

    Call it before the transaction locks any other row. The shared lock makes a reset wait
    for every transaction that has already joined, so afterwards the incidents that survive
    are exactly the ones whose events carry the new epoch. Taking it first keeps the lock
    order the same as the reset's (epoch, then rows), so the two cannot deadlock.
    """
    if not settings.events_enabled:
        return None
    wanted = [EventEpochDB.epoch]
    if db.get_bind().dialect.name == "postgresql":
        # Same round trip: tell the relay there may be work once this transaction commits.
        # PostgreSQL sends one notification per transaction however often this runs.
        wanted.append(func.pg_notify(WAKE_CHANNEL, ""))
    held = select(*wanted).where(EventEpochDB.id == 1).with_for_update(read=True)
    row = db.execute(held).first()
    if row is None:
        raise RuntimeError("event_epoch has no row; startup creates it")
    return row[0]


def emit(db: Session, event_type: str, incident_id: int, data: dict) -> None:
    """Add an event to the caller's transaction. It is published only if that commits."""
    epoch = join_epoch(db)
    if epoch is None:
        return
    db.add(
        OutboxDB(
            epoch=epoch,
            key=str(incident_id),
            type=event_type,
            payload={"incident_id": incident_id, **data},
            traceparent=telemetry.traceparent(),
            created_at=utcnow(),
        )
    )
    metrics.EVENTS_WRITTEN.labels(event_type).inc()


def start_new_epoch(db: Session) -> None:
    """Called by a reset before it deletes anything. Waits for transactions that joined the
    current epoch; the ones that start later wait for the reset and see the new epoch."""
    db.execute(
        update(EventEpochDB).where(EventEpochDB.id == 1).values(epoch=EventEpochDB.epoch + 1)
    )
    epoch = join_epoch(db)
    if epoch is not None:  # so listeners hear about a reset that is followed by silence
        db.add(
            OutboxDB(
                epoch=epoch,
                key="system",
                type=SYSTEM_RESET,
                payload={},
                traceparent=telemetry.traceparent(),
                created_at=utcnow(),
            )
        )


def seed_epoch(db: Session) -> None:
    if db.get(EventEpochDB, 1) is None:
        db.add(EventEpochDB(id=1, epoch=1))
        db.flush()
