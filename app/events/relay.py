"""The relay: publish what is in the outbox, then mark it published.

    python -m app.events.relay

The rows of a batch stay locked until the broker has acknowledged every event in it, and
only then are they marked. If the relay dies in between, the batch is published again by
whoever runs next: an event can reach the topic twice, never zero times. Several relays can
run side by side; `SKIP LOCKED` gives each a different batch.
"""

import contextlib
import json
import signal
import threading
import time
from dataclasses import replace
from datetime import timedelta
from typing import Protocol

from loguru import logger
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core import telemetry
from app.core.config import settings
from app.events import outbox
from app.events.projector import Event
from app.models.models import OutboxDB

BATCH = 200
IDLE_WAIT_S = 1.0  # how long to sleep when nothing wakes the relay
KEEP_PUBLISHED = timedelta(hours=24)


class PublishFailed(RuntimeError):
    """The broker did not acknowledge every event of a batch."""


class Publisher(Protocol):
    def publish(self, events: list[Event]) -> None:
        """Return only when the broker holds every event; raise PublishFailed otherwise."""


def drain_once(db: Session, publisher: Publisher, batch: int = BATCH) -> int:
    """Publish up to `batch` waiting events, oldest first. Returns how many."""
    rows = db.scalars(
        select(OutboxDB)
        .where(OutboxDB.published_at.is_(None))
        .order_by(OutboxDB.id)
        .limit(batch)
        .with_for_update(skip_locked=True)
    ).all()
    if not rows:
        db.rollback()
        return 0
    # One span per event, open until the broker has the batch. The event leaves carrying
    # it, so whoever applies the event continues the same trace.
    picked_up = outbox.utcnow()
    events, spans = [], []
    for event in map(Event.from_outbox, rows):
        span = telemetry.start(
            f"relay.publish {event.type}",
            parent=event.traceparent,
            event_id=event.id,
            waited_ms=round((picked_up - event.occurred_at).total_seconds() * 1000, 1),
        )
        spans.append(span)
        events.append(replace(event, traceparent=span.traceparent or event.traceparent))
    try:
        try:
            publisher.publish(events)
        except BaseException as exc:
            for span in spans:
                span.end(exc)
            raise
        for span in spans:
            span.end()
        db.execute(
            update(OutboxDB)
            .where(OutboxDB.id.in_([row.id for row in rows]))
            .values(published_at=outbox.utcnow())
            .execution_options(synchronize_session=False)
        )
        db.commit()
    except BaseException:
        db.rollback()  # the rows stay unpublished and are sent again
        raise
    return len(rows)


def backlog(db: Session) -> tuple[int, float]:
    """How many events wait, and for how long the oldest has (seconds)."""
    waiting, oldest = db.execute(
        select(func.count(OutboxDB.id), func.min(OutboxDB.created_at)).where(
            OutboxDB.published_at.is_(None)
        )
    ).one()
    db.rollback()
    age = (outbox.utcnow() - oldest).total_seconds() if oldest is not None else 0.0
    return waiting, max(age, 0.0)


def _backlog_after_failure(db: Session) -> tuple[int, float] | None:
    """The backlog after a batch failed, or None when the database cannot be asked.

    The backlog is what tells an operator that events are stuck, and a batch that fails is
    when it grows. Reporting it only after a batch that worked left it at zero for as long
    as the broker was down.
    """
    try:
        db.rollback()
        return backlog(db)
    except SQLAlchemyError:
        return None


def prune(db: Session) -> int:
    """Forget events that were published long ago."""
    cutoff = outbox.utcnow() - KEEP_PUBLISHED
    gone = db.execute(delete(OutboxDB).where(OutboxDB.published_at < cutoff)).rowcount
    db.commit()
    return gone


class KafkaPublisher:
    """An idempotent producer: retries inside one producer session cannot duplicate or reorder."""

    def __init__(self, topic: str) -> None:
        from confluent_kafka import Producer

        from app.events import topics

        self._topic = topic
        self._producer = Producer(
            topics.client(
                **{
                    "client.id": "sentinel-relay",
                    "enable.idempotence": True,  # implies acks=all
                    "linger.ms": 5,
                    "compression.type": "lz4",
                    "message.timeout.ms": 10_000,  # after this a message has failed for good
                }
            )
        )
        # Connect and learn the topic now. Otherwise the first batch pays for it, and the
        # first events after a restart wait a few hundred milliseconds longer than the rest.
        self._producer.list_topics(topic, timeout=10)

    def publish(self, events: list[Event]) -> None:
        failed: list[str] = []

        def delivered(err, _msg) -> None:
            if err is not None:
                failed.append(str(err))

        for event in events:
            self._producer.produce(
                self._topic,
                key=event.key,
                value=json.dumps(event.to_wire(), separators=(",", ":")),
                headers={"type": event.type, "epoch": str(event.epoch), "event_id": str(event.id)},
                on_delivery=delivered,
            )
        # Longer than message.timeout.ms, so every message is delivered or failed by now.
        still_queued = self._producer.flush(15)
        if still_queued:
            self._producer.purge()
            self._producer.flush(1)
            raise PublishFailed(f"{still_queued} events were not acknowledged in time")
        if failed:
            raise PublishFailed(f"{len(failed)} events failed, first: {failed[0]}")


class _Wakeup:
    """Sleeps until a transaction that wrote events commits, or IDLE_WAIT_S passes."""

    def __init__(self, sqlalchemy_url) -> None:
        self._url = sqlalchemy_url
        self._conn = None

    def wait(self, stop: threading.Event) -> None:
        if self._url.get_backend_name() != "postgresql":
            stop.wait(IDLE_WAIT_S)
            return
        import psycopg

        try:
            if self._conn is None or self._conn.closed:
                dsn = self._url.set(drivername="postgresql").render_as_string(hide_password=False)
                self._conn = psycopg.connect(dsn, autocommit=True)
                self._conn.execute(f"LISTEN {outbox.WAKE_CHANNEL}")
                return  # something may have been written while nobody listened: look now
            for _ in self._conn.notifies(timeout=IDLE_WAIT_S, stop_after=1):
                pass
        except psycopg.Error:
            logger.warning("Lost the LISTEN connection; polling until it is back")
            self.close()
            stop.wait(IDLE_WAIT_S)

    def close(self) -> None:
        if self._conn is not None:
            with contextlib.suppress(Exception):
                self._conn.close()
            self._conn = None


def run(stop: threading.Event, publisher: Publisher, session_factory, url, metrics=None) -> None:
    wakeup = _Wakeup(url)
    pause, last_prune = 0.0, 0.0
    try:
        while not stop.is_set():
            with session_factory() as db:
                try:
                    published = drain_once(db, publisher)
                    pause = 0.0
                    if metrics is not None:
                        metrics.published(published, *backlog(db))
                    if time.monotonic() - last_prune > 600:
                        last_prune = time.monotonic()
                        prune(db)
                except (PublishFailed, SQLAlchemyError) as exc:
                    pause = min(max(pause * 2, 0.5), 10.0)
                    logger.warning("Relay will retry in {s:.1f}s: {e}", s=pause, e=exc)
                    if metrics is not None:
                        metrics.failed(_backlog_after_failure(db))
                    stop.wait(pause)
                    continue
            if published < BATCH:
                wakeup.wait(stop)
    finally:
        wakeup.close()


def main() -> None:
    from app.core.database import SessionLocal, engine
    from app.events import metrics, topics

    telemetry.setup("sentinel-relay")
    topics.ensure(settings.kafka_topic)
    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    logger.info("Relay publishing to {t}", t=settings.kafka_topic)
    run(
        stop,
        KafkaPublisher(settings.kafka_topic),
        SessionLocal,
        engine.url,
        metrics.relay(),
    )
    logger.info("Relay stopped")


if __name__ == "__main__":
    main()
