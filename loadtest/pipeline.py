"""Load the API while its relay and projector are being killed, then check nothing was lost.

    python -m loadtest.pipeline --base http://127.0.0.1:8000 \\
        --db postgresql+psycopg://postgres:postgres@localhost:5432/sentinel_test \\
        --bootstrap 127.0.0.1:9092 --reports 600

The API must already run with EVENTS_ENABLED=true against the same database and broker. The
relay and the projector are started here (--relays and --projectors for more than one of
each), because this script kills them: SIGKILL, with no chance to finish anything, about
once a second while the load runs, and starts them again.
Like loadtest.race it wipes the database it is pointed at.

When the load is over it waits for the outbox to drain and the projector to catch up, and
then counts:

- lost_events: events written to the outbox that never reached the topic
- projection_differences: incidents where `incident_facts` disagrees with the tables
- rebuild_differences: the same, after throwing the projection away and replaying the topic
- every invariant of loadtest.race

It also reports what the kills did that is expected and harmless: how many events are in
the topic twice, and how many arrived behind a later event for the same incident.

With --poison N it also puts N messages on the topic that can never be applied (not JSON, an
unknown type, a wrong field, a value the database refuses) while the load runs, and counts
the ones that did not end up in the dead-letter topic.

With --live N it measures something else: N reports, one at a time, and for each the time
until a WebSocket client receives a state that contains the new incident.

Exit status is 1 if anything was lost or differs.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import random
import signal
import subprocess
import sys
import time
from datetime import datetime
from typing import Any

import httpx
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from loadtest import race

MODULES = {"relay": "app.events.relay", "projector": "app.events.consumer"}


class Workers:
    """Relays and projectors as child processes that can be killed and restarted."""

    def __init__(self, args: argparse.Namespace) -> None:
        self._env = {
            **os.environ,
            "DATABASE_URL": args.db,
            "EVENTS_ENABLED": "true",
            "KAFKA_BOOTSTRAP_SERVERS": args.bootstrap,
            "KAFKA_TOPIC": args.topic,
            "METRICS_PORT": "0",
            "LOG_LEVEL": "WARNING",
        }
        self.names = [f"relay-{n}" for n in range(1, args.relays + 1)] + [
            f"projector-{n}" for n in range(1, args.projectors + 1)
        ]
        self._procs: dict[str, subprocess.Popen] = {}
        self._log_dir = args.log_dir
        self.kills: dict[str, int] = dict.fromkeys(MODULES, 0)
        if self._log_dir:
            os.makedirs(self._log_dir, exist_ok=True)

    def start(self, name: str) -> None:
        command = [sys.executable, "-m", MODULES[name.split("-")[0]]]
        # A projector keeps its name across restarts, so it gets its partitions back.
        env = {**self._env, "PROJECTOR_INSTANCE": name}
        if self._log_dir:
            with open(os.path.join(self._log_dir, f"{name}.log"), "ab") as log:
                self._procs[name] = subprocess.Popen(command, env=env, stdout=log, stderr=log)
            return
        self._procs[name] = subprocess.Popen(
            command, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )

    def kill(self, name: str) -> None:
        proc = self._procs[name]
        proc.send_signal(signal.SIGKILL)
        proc.wait()
        self.kills[name.split("-")[0]] += 1

    def stop_all(self) -> None:
        for proc in self._procs.values():
            proc.terminate()
        for proc in self._procs.values():
            with contextlib.suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=10)
            if proc.poll() is None:
                proc.kill()


async def _chaos(workers: Workers, rng: random.Random, every: float, done: asyncio.Event) -> None:
    while not done.is_set():
        await asyncio.sleep(rng.uniform(0.5 * every, 1.5 * every))
        if done.is_set():
            return
        name = rng.choice(workers.names)
        workers.kill(name)
        await asyncio.sleep(rng.uniform(0.1, 0.6))  # stay down for a moment
        workers.start(name)


def _wait_for_projectors(bootstrap: str, names: set[str], timeout: float = 60.0) -> float:
    """Wait until the consumer group is exactly this run's projectors. Returns how long it took.

    Counting members is not enough. A projector that was stopped just before the run (the
    one `docker compose` started, say) stays in the group until its session times out, and
    keeps its partitions until then: the group looks ready while nothing is being applied.
    """
    from confluent_kafka import ConsumerGroupState, KafkaException
    from confluent_kafka.admin import AdminClient

    from app.events.consumer import GROUP

    admin = AdminClient({"bootstrap.servers": bootstrap})
    started = time.perf_counter()
    while time.perf_counter() - started < timeout:
        try:
            group = admin.describe_consumer_groups([GROUP], request_timeout=5)[GROUP].result()
            members = {member.group_instance_id for member in group.members}
            if group.state == ConsumerGroupState.STABLE and members == names:
                return time.perf_counter() - started
        except KafkaException:
            pass
        time.sleep(0.25)
    raise RuntimeError("the projectors did not all join the consumer group")


def _wait_for_relay(db_url: str, timeout: float = 60.0) -> None:
    """Wait until the relay has published the reset event, so the load meets a running relay
    and the delays measured are the pipeline's, not a process still starting."""
    from app.events import relay

    engine = create_engine(db_url)
    started = time.perf_counter()
    try:
        while time.perf_counter() - started < timeout:
            with Session(engine) as db:
                if relay.backlog(db)[0] == 0:
                    return
            time.sleep(0.1)
    finally:
        engine.dispose()
    raise RuntimeError("the relay did not publish what was waiting in the outbox")


POISON = {"loadtest": "poison"}  # a header: these are not events, and are not counted as such


def _poison_bodies(epoch: int, n: int) -> bytes:
    """One of four things the projector must set aside, never stop on."""
    event = {"id": 10**12 + n, "epoch": epoch, "key": f"poison-{n}", "occurred_at": "2026-01-01T00:00:00"}
    kinds = (
        b"\xff\xfe this is not JSON",
        json.dumps({**event, "type": "incident.teleported", "data": {"incident_id": n}}).encode(),
        json.dumps(
            {**event, "type": "unit.dispatched", "data": {"incident_id": n, "unit_id": "seven"}}
        ).encode(),
        json.dumps(  # well formed, but no integer column can hold it
            {
                **event,
                "type": "unit.dispatched",
                "data": {"incident_id": n, "unit_id": 2**70, "distance_km": 1.0, "reason": "OPTIMAL"},
            }
        ).encode(),
    )
    return kinds[n % len(kinds)]


async def _poison(args: argparse.Namespace, epoch: int, done: asyncio.Event) -> None:
    """Spread the poison over the load; whatever is left goes out when the load ends."""
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": args.bootstrap})
    for n in range(args.poison):
        producer.produce(
            args.topic, key=f"poison-{n}", value=_poison_bodies(epoch, n), headers=POISON
        )
        producer.poll(0)
        if not done.is_set():
            await asyncio.sleep(0.2)
    if producer.flush(15):
        raise RuntimeError("the broker did not take the poison messages")


def _ends(bootstrap: str, topic: str) -> dict[int, int]:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": "sentinel-loadtest", "enable.auto.commit": False}
    )
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        return {
            p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
            for p in partitions
        }
    finally:
        consumer.close()


def _dead_lettered(bootstrap: str, topic: str, since: dict[int, int], want: int) -> dict[str, int]:
    """The poison messages that reached the dead-letter topic since `since`, by key."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": "sentinel-loadtest", "enable.auto.commit": False}
    )
    consumer.assign([TopicPartition(topic, p, offset) for p, offset in since.items()])
    copies: dict[str, int] = {}
    deadline = time.perf_counter() + 30
    try:
        while len(copies) < want and time.perf_counter() < deadline:
            message = consumer.poll(1.0)
            if message is None or message.error() is not None:
                continue
            key = (message.key() or b"").decode(errors="replace")
            if key.startswith("poison-"):
                copies[key] = copies.get(key, 0) + 1
    finally:
        consumer.close()
    return copies


def _epoch(db_url: str) -> int:
    engine = create_engine(db_url)
    with engine.connect() as conn:
        epoch = int(conn.execute(text("SELECT epoch FROM event_epoch WHERE id = 1")).scalar_one())
    engine.dispose()
    return epoch


def _read_topic(bootstrap: str, topic: str, epoch: int) -> list[dict[str, Any]]:
    """Every event of `epoch` in the topic, in the order each partition holds them."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

    consumer = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": "sentinel-loadtest", "enable.auto.commit": False}
    )
    partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    ends = {
        p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
        for p in partitions
    }
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions if ends[p]])
    waiting = {p for p in partitions if ends[p]}
    events: list[dict[str, Any]] = []
    while waiting:
        message = consumer.poll(5.0)
        if message is None:
            raise RuntimeError(f"the topic stopped answering with partitions {waiting} unread")
        if message.error() is not None:
            continue
        if message.offset() >= ends[message.partition()] - 1:
            waiting.discard(message.partition())
        if dict(message.headers() or []).get("loadtest") == b"poison":
            continue
        try:
            body = json.loads(message.value())
        except (TypeError, ValueError):
            continue
        if isinstance(body, dict) and body.get("epoch") == epoch:
            events.append(body)
    consumer.close()
    return events


def _refuse_a_reused_topic(args: argparse.Namespace, epoch: int) -> None:
    """Events are told apart by epoch and id, and both start again in a database that was
    dropped and created again. A topic that outlived such a database holds events that look
    like this run's. Say so now, instead of reporting them as duplicates and differences."""
    engine = create_engine(args.db)
    with engine.connect() as conn:
        mine = {
            row[0]
            for row in conn.execute(text("SELECT id FROM outbox WHERE epoch = :e"), {"e": epoch})
        }
    engine.dispose()
    foreign = [e for e in _read_topic(args.bootstrap, args.topic, epoch) if e["id"] not in mine]
    if foreign:
        raise SystemExit(
            f"{args.topic} already holds {len(foreign)} events of epoch {epoch} that this "
            "database never wrote: the database was recreated and the topic was not. "
            "Delete the topic, or point the API and this test at a new one (KAFKA_TOPIC)."
        )


def _differences(db_url: str) -> tuple[dict[str, list[int]], int]:
    from app.events import projector, relay

    engine = create_engine(db_url)
    with Session(engine) as db:
        found = projector.differences(db)
        waiting, _ = relay.backlog(db)
    engine.dispose()
    return found, waiting


def _wait_until_caught_up(db_url: str, timeout: float) -> tuple[dict[str, list[int]], int, float]:
    started = time.perf_counter()
    while True:
        found, waiting = _differences(db_url)
        elapsed = time.perf_counter() - started
        if (waiting == 0 and not any(found.values())) or elapsed > timeout:
            return found, waiting, elapsed
        time.sleep(0.25)


def _rebuild(db_url: str, epoch: int, events: list[dict[str, Any]]) -> dict[str, list[int]]:
    """Throw the projection away and build it again from what the topic holds."""
    from app.events import projector

    engine = create_engine(db_url)
    with Session(engine) as db:
        db.execute(text("DELETE FROM incident_facts WHERE epoch = :e"), {"e": epoch})
        for body in events:
            projector.apply(db, projector.Event.from_wire(body))
        db.commit()
        found = projector.differences(db)
    engine.dispose()
    return found


def _delays(db_url: str, epoch: int, answered: dict[int, datetime]) -> dict[str, Any]:
    """How long the projection took to hold each reported incident, measured two ways."""
    engine = create_engine(db_url)
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT incident_id, reported_at, projected_at FROM incident_facts "
                "WHERE epoch = :e AND reported_at IS NOT NULL AND projected_at IS NOT NULL"
            ),
            {"e": epoch},
        ).all()
    engine.dispose()
    # From the event being written. It is written inside the request's transaction, so this
    # includes whatever the request still had to do before it committed.
    written = [max((projected - reported).total_seconds(), 0.0) for _, reported, projected in rows]
    # From the caller getting its answer, which is after the commit: what a client that
    # reads the projection straight after its own request would have to wait.
    waits = [
        (projected - answered[incident_id]).total_seconds()
        for incident_id, _, projected in rows
        if incident_id in answered
    ]
    return {
        "after_event_was_written": race._percentiles(written),
        "after_caller_was_answered": {
            "reports": len(waits),
            "already_projected": sum(1 for wait in waits if wait <= 0),
            **race._percentiles([max(wait, 0.0) for wait in waits]),
        },
    }


async def _load(
    args: argparse.Namespace, workers: Workers, answered: dict[int, datetime], epoch: int
) -> dict[str, Any]:
    done = asyncio.Event()
    side = []
    if args.kill_every > 0:
        side.append(_chaos(workers, random.Random(args.seed), args.kill_every, done))
    if args.poison:
        side.append(_poison(args, epoch, done))
    tasks = [asyncio.create_task(job) for job in side]
    try:
        return await race.run(args, answered)
    finally:
        done.set()
        await asyncio.gather(*tasks)


async def _live(args: argparse.Namespace) -> dict[str, Any]:
    """Report one incident at a time and time how long a WebSocket client waits to see it."""
    from websockets.asyncio.client import connect

    url = args.base.replace("http", "ws", 1) + "/ws/updates"
    waits: list[float] = []
    missed = 0
    async with (
        connect(url, max_size=None) as socket,
        httpx.AsyncClient(
            base_url=args.base, headers={"x-api-key": args.api_key}, timeout=30
        ) as client,
    ):
        for n in range(args.live):
            body = {
                "type": race.TYPES[n % len(race.TYPES)],
                "description": f"live-{n}",
                "location": {"lat": race.CENTER[0], "lon": race.CENTER[1]},
            }
            sent = time.perf_counter()
            resp = await client.post("/incidents", json=body)
            resp.raise_for_status()
            incident_id = resp.json()[0]["id"]
            try:
                async with asyncio.timeout(args.live_timeout):
                    while True:
                        state = json.loads(await socket.recv())
                        if any(i["id"] == incident_id for i in state["incidents"]):
                            waits.append(time.perf_counter() - sent)
                            break
            except TimeoutError:
                missed += 1
            await asyncio.sleep(0.3)  # let the push gap pass: one report, one push
    return {
        "reports": args.live,
        "not_pushed_within_timeout": missed,
        "report_sent_to_client_has_it": race._percentiles(waits),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--db", required=True, help="SQLAlchemy URL of the API's database")
    parser.add_argument("--bootstrap", default="127.0.0.1:9092")
    parser.add_argument("--topic", default="sentinel.incidents")
    parser.add_argument("--api-key", default="sentinel-dev-key")
    parser.add_argument("--reports", type=int, default=600)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--resolve-share", type=float, default=0.5)
    parser.add_argument("--units-per-type", type=int, default=2)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument(
        "--kill-every", type=float, default=1.0, help="seconds between kills; 0 for none"
    )
    parser.add_argument(
        "--poison", type=int, default=0, help="messages that can never be applied, sent meanwhile"
    )
    parser.add_argument("--relays", type=int, default=1, help="relay processes to run")
    parser.add_argument("--projectors", type=int, default=1, help="projector processes to run")
    parser.add_argument("--catch-up-timeout", type=float, default=120.0)
    parser.add_argument("--live", type=int, default=0, help="measure live updates instead")
    parser.add_argument("--live-timeout", type=float, default=5.0)
    parser.add_argument("--log-dir", default=None, help="keep the relay's and projector's output")
    parser.add_argument("--out", default=None, help="also write the result JSON here")
    args = parser.parse_args()

    race.reset(args.db, args.units_per_type)
    epoch = _epoch(args.db)
    workers = Workers(args)
    for name in workers.names:
        workers.start(name)
    try:
        _wait_for_projectors(
            args.bootstrap, {name for name in workers.names if name.startswith("projector-")}
        )
        _wait_for_relay(args.db)
        _refuse_a_reused_topic(args, epoch)
        if args.live:
            result: dict[str, Any] = {"live": asyncio.run(_live(args))}
            failed = result["live"]["not_pushed_within_timeout"]
        else:
            answered: dict[int, datetime] = {}
            from app.events import topics

            dead_letter_topic = topics.dead_letter(args.topic)
            dead_before = _ends(args.bootstrap, dead_letter_topic) if args.poison else {}
            result = asyncio.run(_load(args, workers, answered, epoch))
            differences, waiting, seconds = _wait_until_caught_up(args.db, args.catch_up_timeout)
            in_topic = _read_topic(args.bootstrap, args.topic, epoch)
            engine = create_engine(args.db)
            with engine.connect() as conn:
                written = {
                    row[0]
                    for row in conn.execute(
                        text("SELECT id FROM outbox WHERE epoch = :e"), {"e": epoch}
                    )
                }
            engine.dispose()
            seen: dict[str, int] = {}
            behind = 0
            for body in in_topic:
                if body["id"] < seen.get(body["key"], 0):
                    behind += 1
                seen[body["key"]] = max(body["id"], seen.get(body["key"], 0))
            ids = [body["id"] for body in in_topic]
            delays = _delays(args.db, epoch, answered)  # before the rebuild replaces projected_at
            rebuilt = _rebuild(args.db, epoch, in_topic)
            result["pipeline"] = {
                "kills": workers.kills,
                "events_written": len(written),
                "events_in_topic": len(ids),
                "published_twice_or_more": len(ids) - len(set(ids)),
                "arrived_behind_a_later_event": behind,
                "seconds_to_catch_up_after_load": round(seconds, 2),
                "projection_delay": delays,
                "lost_events": len(written - set(ids)),
                "still_unpublished": waiting,
                "projection_differences": differences,
                "rebuild_differences": rebuilt,
            }
            not_set_aside = 0
            if args.poison:
                copies = _dead_lettered(
                    args.bootstrap, dead_letter_topic, dead_before, args.poison
                )
                not_set_aside = args.poison - len(copies)
                result["pipeline"]["poison"] = {
                    "sent": args.poison,
                    "dead_lettered": len(copies),
                    "dead_lettered_more_than_once": sum(1 for n in copies.values() if n > 1),
                }
            failed = (
                result["broken_total"]
                + not_set_aside
                + len(written - set(ids))
                + waiting
                + sum(len(v) for v in differences.values())
                + sum(len(v) for v in rebuilt.values())
            )
    finally:
        workers.stop_all()

    print(json.dumps(result, indent=2))
    if args.out:
        with open(args.out, "w") as fh:
            json.dump(result, fh, indent=2)
            fh.write("\n")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
