"""The projector process: consume the topic, apply each event, then commit the offset.

    python -m app.events.consumer

Offsets are committed only after the database transaction that applied the batch. A crash
in between means the batch is read again, which is harmless because applying is idempotent.

Two kinds of failure are kept apart:

- The database or broker is unreachable. Nothing is wrong with the events, so nothing is
  skipped: the consumer goes back to the start of the batch and tries again, for as long
  as it takes.
- One event cannot be applied however often it is tried (not JSON, a missing field, a value
  the database refuses). It goes to the dead-letter topic with the reason, and the rest of
  the partition carries on. One bad event must not stop every event behind it.
"""

import contextlib
import json
import os
import signal
import socket
import threading
from dataclasses import dataclass
from typing import Protocol

from loguru import logger
from sqlalchemy.exc import InterfaceError, OperationalError, SQLAlchemyError

from app.core import telemetry
from app.core.config import settings
from app.events import outbox, topics
from app.events.projector import Event, MalformedEvent, apply, prune_old_epochs

GROUP = "sentinel-projector"
BATCH = 200
Unreachable = (OperationalError, InterfaceError)  # includes deadlocks: retry, never skip


@dataclass(frozen=True)
class Record:
    """What the projector needs from a Kafka message."""

    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


class DeadLetters(Protocol):
    def send(self, record: Record, reason: str) -> None:
        """Return only when the dead-letter topic holds the record."""


@dataclass
class Outcome:
    applied: int
    dead: int
    delays: list[float]


def _parse(record: Record) -> Event:
    try:
        return Event.from_wire(json.loads(record.value or b""))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise MalformedEvent(f"not JSON: {exc}") from exc


class _Refused(Exception):
    """The database refused one event of a batch that was applied without savepoints."""


def _apply_all(db, events: list[tuple[Record, Event]], *, one_by_one: bool):
    applied: list[Event] = []
    rejected: list[tuple[Record, str]] = []
    for record, event in events:
        try:
            with telemetry.span(
                f"projector.apply {event.type}",
                parent=event.traceparent,
                event_id=event.id,
                partition=record.partition,
                offset=record.offset,
            ):
                if one_by_one:
                    with db.begin_nested():  # a savepoint: a refusal undoes this event only
                        apply(db, event)
                else:
                    apply(db, event)
            applied.append(event)
        except Unreachable:
            raise
        except MalformedEvent as exc:  # raised before anything is sent to the database
            rejected.append((record, str(exc)))
        except SQLAlchemyError as exc:
            if not one_by_one:
                raise _Refused from exc
            rejected.append((record, f"{type(exc).__name__}: {exc}"))
    return applied, rejected


def handle(session_factory, records: list[Record], dead_letters: DeadLetters) -> Outcome:
    """Apply a batch in one transaction. Raises when the database is unreachable."""
    events: list[tuple[Record, Event]] = []
    unreadable: list[tuple[Record, str]] = []
    for record in records:
        try:
            events.append((record, _parse(record)))
        except MalformedEvent as exc:
            unreadable.append((record, str(exc)))

    with session_factory() as db:
        try:
            try:
                applied, refused = _apply_all(db, events, one_by_one=False)
            except _Refused:
                # Rare, so the common case pays for no savepoints: start the batch again
                # and fence every event off, to find the one the database will not take.
                db.rollback()
                applied, refused = _apply_all(db, events, one_by_one=True)
            db.commit()
        except BaseException:
            db.rollback()
            raise
        now = outbox.utcnow()
    rejected = unreadable + refused

    for record, reason in rejected:
        logger.error(
            "Dead letter: partition {p} offset {o}: {r}",
            p=record.partition,
            o=record.offset,
            r=reason[:300],
        )
        dead_letters.send(record, reason)
    delays = [(now - event.occurred_at).total_seconds() for event in applied]
    return Outcome(len(applied), len(rejected), delays)


class KafkaDeadLetters:
    def __init__(self, topic: str) -> None:
        from confluent_kafka import Producer

        self._source = topic
        self._topic = topics.dead_letter(topic)
        self._producer = Producer(topics.client(**{"enable.idempotence": True}))

    def send(self, record: Record, reason: str) -> None:
        from confluent_kafka import KafkaException

        self._producer.produce(
            self._topic,
            key=record.key,
            value=record.value,
            headers={
                "reason": reason[:1000],
                "source": f"{self._source}[{record.partition}]@{record.offset}",
            },
        )
        if self._producer.flush(15):
            raise KafkaException("the dead-letter topic did not acknowledge in time")


def run(stop: threading.Event, session_factory, metrics=None) -> None:
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    topic = settings.kafka_topic
    consumer = Consumer(
        topics.client(
            **{
                "group.id": GROUP,
                # A fixed identity per instance: a projector that comes back after a crash
                # gets its partitions back at once, instead of the group first waiting out
                # the session timeout of the process that died and then rebalancing.
                "group.instance.id": os.environ.get("PROJECTOR_INSTANCE") or socket.gethostname(),
                "session.timeout.ms": 10_000,  # one that stays away is replaced after this
                "enable.auto.commit": False,  # committed by hand, after the database has it
                "auto.offset.reset": "earliest",
                "partition.assignment.strategy": "cooperative-sticky",
            }
        )
    )
    dead_letters = KafkaDeadLetters(topic)
    consumer.subscribe([topic])
    pause, batches = 0.0, 0
    try:
        while not stop.is_set():
            # Wait for one message, then take what has already arrived behind it. Asking
            # for a full batch would hold the first event back until 199 more turn up.
            first = consumer.poll(1.0)
            if first is None:
                continue
            arrived = [first, *consumer.consume(BATCH - 1, timeout=0.005)]
            messages = [m for m in arrived if m.error() is None]
            if not messages:
                continue
            records = [Record(m.partition(), m.offset(), m.key(), m.value()) for m in messages]
            try:
                outcome = handle(session_factory, records, dead_letters)
                consumer.commit(asynchronous=False)
                pause = 0.0
            except (*Unreachable, KafkaException) as exc:
                # Read the same batch again: go back to its first offset in each partition.
                rewind: dict[int, int] = {}
                for record in records:
                    rewind[record.partition] = min(
                        record.offset, rewind.get(record.partition, record.offset)
                    )
                for partition, offset in rewind.items():
                    # A partition that went to another projector meanwhile cannot be
                    # rewound here, and need not be: its new owner starts from the last
                    # committed offset, which is before this batch.
                    with contextlib.suppress(KafkaException):
                        consumer.seek(TopicPartition(topic, partition, offset))
                pause = min(max(pause * 2, 0.5), 10.0)
                logger.warning("Projector will retry in {s:.1f}s: {e}", s=pause, e=exc)
                stop.wait(pause)
                continue
            batches += 1
            if metrics is not None:
                metrics.handled(outcome.applied, outcome.dead, outcome.delays)
                for assigned in consumer.assignment():
                    _low, high = consumer.get_watermark_offsets(assigned, cached=True)
                    position = consumer.position([assigned])[0].offset
                    if high >= 0 and position >= 0:
                        metrics.lag(assigned.partition, high - position)
            if batches % 500 == 0:
                with session_factory() as db:
                    prune_old_epochs(db)
                    db.commit()
    finally:
        consumer.close()


def main() -> None:
    from app.core.database import SessionLocal, engine
    from app.events import metrics

    telemetry.setup("sentinel-projector", engine=engine)
    topics.ensure(settings.kafka_topic)
    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    logger.info("Projector consuming {t} as {g}", t=settings.kafka_topic, g=GROUP)
    run(stop, SessionLocal, metrics.projector())
    logger.info("Projector stopped")


if __name__ == "__main__":
    main()
