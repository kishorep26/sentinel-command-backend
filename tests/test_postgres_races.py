"""Real races, on PostgreSQL: many threads, each with its own connection, started together.

Skipped unless SENTINEL_TEST_DATABASE_URL points at a PostgreSQL database that may be wiped,
for example postgresql+psycopg://postgres:postgres@localhost:5432/sentinel_test. SQLite cannot
run these: it takes one writer at a time, so nothing ever interleaves.
"""

import os
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import settings
from app.events import outbox, projector, relay
from app.models.models import (
    AgentDB,
    Base,
    DispatchDB,
    EventEpochDB,
    IncidentDB,
    IncidentHistoryDB,
    OutboxDB,
)
from app.routers.admin import reset_system
from app.services import dispatch as dispatch_service
from app.services import quota, simulation
from loadtest.race import check

URL = os.environ.get("SENTINEL_TEST_DATABASE_URL", "")
pytestmark = pytest.mark.skipif(
    not URL.startswith("postgresql"), reason="SENTINEL_TEST_DATABASE_URL is not PostgreSQL"
)

THREADS = 24


@pytest.fixture
def pg() -> Iterator[sessionmaker[Session]]:
    engine = create_engine(URL, pool_size=THREADS + 4, max_overflow=0)
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA public CASCADE"))
        conn.execute(text("CREATE SCHEMA public"))
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine, autoflush=False)
    engine.dispose()


def _unit(name: str, kind: str, lat: float = 40.78) -> AgentDB:
    return AgentDB(
        name=name,
        type=kind,
        icon="",
        status="available",
        lat=lat,
        lon=-73.97,
        fuel=100.0,
        stress=0.0,
        role="standard",
    )


def _seed_units(make: sessionmaker[Session], per_type: int = 2) -> None:
    with make() as db:
        for kind in ("fire", "medical", "police"):
            for n in range(per_type):
                db.add(_unit(f"{kind} {n}", kind, 40.78 + n * 0.01))
        db.commit()


def together[T](make: sessionmaker[Session], jobs: list[Callable[[Session], T]]) -> list[T]:
    """Run every job in its own thread and session, released at the same instant."""
    gate = threading.Barrier(len(jobs))

    def run(job: Callable[[Session], T]) -> T:
        with make() as db:
            gate.wait(timeout=30)
            return job(db)

    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        return [f.result(timeout=60) for f in [pool.submit(run, job) for job in jobs]]


def test_reports_resolves_and_ticks_at_once_leave_every_invariant_intact(pg):
    _seed_units(pg)
    kinds = ("fire", "medical", "police")

    def report(n: int) -> Callable[[Session], tuple[int, str, str]]:
        def job(db: Session) -> tuple[int, str, str]:
            opened = dispatch_service.open_incident(
                db, kinds[n % 3], f"report {n}", 40.78 + n * 0.001, -73.97
            )
            return opened.id, opened.description, f"report {n}"

        return job

    for wave in range(4):
        opened = together(pg, [report(wave * 100 + n) for n in range(THREADS)])
        # each caller got the incident it created, not a neighbour's
        assert all(got == sent for _, got, sent in opened)
        assert len({incident_id for incident_id, _, _ in opened}) == THREADS

        # the next wave of reports races with resolves (each sent twice) and with ticks
        ids = [incident_id for incident_id, _, _ in opened[: THREADS // 2]]
        jobs: list[Callable[[Session], object]] = [
            (lambda db, i=i: dispatch_service.resolve_incident(db, i)) for i in ids for _ in "ab"
        ]
        jobs += [simulation.tick for _ in range(4)]
        jobs += [report(wave * 100 + 50 + n) for n in range(THREADS // 2)]
        together(pg, jobs)

        assert check(URL) == {
            "double_dispatch": 0,
            "unit_mismatch": 0,
            "unassigned": 0,
            "response_drift": 0,
            "success_drift": 0,
            "duplicate_resolve": 0,
        }

    with pg() as db:
        assert db.query(IncidentDB).count() == 4 * (THREADS + THREADS // 2)
        done = db.query(IncidentHistoryDB).filter_by(event_type="mission_complete").count()
        assert done == 4 * (THREADS // 2)  # resolved twice each, recorded once each


def test_one_free_unit_and_many_reports_gives_it_to_exactly_one(pg):
    with pg() as db:
        db.add(_unit("Only Engine", "fire"))
        db.commit()

    def report(db: Session) -> int | None:
        return dispatch_service.open_incident(db, "fire", "x", 40.78, -73.97).assigned_agent_id

    units = together(pg, [report] * THREADS)

    with pg() as db:
        only = db.query(AgentDB).filter_by(name="Only Engine").one()
        assert units.count(only.id) == 1 and only.total_responses == 1
        reserves = db.query(AgentDB).filter_by(role="reserve_unit").count()
        assert reserves == THREADS - 1 and len(set(units)) == THREADS


def test_the_hourly_cap_holds_when_everyone_asks_at_once(pg):
    taken = together(pg, [lambda db: quota.take_slot(db, 10)] * THREADS)
    assert taken.count(True) == 10


def test_one_caller_wins_the_tick_when_all_workers_offer_one(pg):
    _seed_units(pg, per_type=1)
    ran = together(pg, [lambda db: simulation.tick_if_due(db, 30)] * THREADS)
    assert ran.count(True) == 1
    with pg() as db:
        assert {round(u.fuel, 2) for u in db.query(AgentDB).all()} == {99.95}  # one tick's worth


def test_workers_starting_together_create_and_seed_once(pg, monkeypatch):
    from app import main

    with pg() as db:
        engine = db.get_bind()
    with engine.begin() as conn:  # an empty database, as on first deploy
        conn.execute(text("DROP SCHEMA public CASCADE"))
        conn.execute(text("CREATE SCHEMA public"))
    monkeypatch.setattr(main, "engine", engine)

    assert together(pg, [lambda db: main._bootstrap_db()] * 8) == [True] * 8
    with pg() as db:
        assert db.query(AgentDB).count() == 6


# ── The event pipeline under the same races ───────────────────────────────────


@pytest.fixture
def events_on(pg, monkeypatch):
    monkeypatch.setattr(settings, "events_enabled", True)
    with pg() as db:
        outbox.seed_epoch(db)
        db.commit()


class Broker:
    """Remembers what it was given. Shared by several relays, as a topic would be."""

    def __init__(self) -> None:
        self.events: list[projector.Event] = []
        self._lock = threading.Lock()

    def publish(self, events: list[projector.Event]) -> None:
        with self._lock:
            self.events.extend(events)


def _publish_and_project(pg, relays: int = 3) -> Broker:
    """Drain the outbox with several relays at once, then apply what they published."""
    broker = Broker()

    def drain(db: Session) -> int:
        total = 0
        while published := relay.drain_once(db, broker, batch=7):
            total += published
        return total

    together(pg, [drain] * relays)
    with pg() as db:
        for event in broker.events:
            projector.apply(db, event)
        db.commit()
    return broker


NOTHING_WRONG = {"missing": [], "unknown": [], "type": [], "dispatch": [], "resolved": []}


def _storm(pg, wave: int) -> list[int]:
    """Reports, then resolves (each twice) racing with ticks and more reports."""
    kinds = ("fire", "medical", "police")

    def report(n: int) -> Callable[[Session], int]:
        return lambda db: dispatch_service.open_incident(
            db, kinds[n % 3], f"report {n}", 40.78 + n * 0.001, -73.97
        ).id

    opened = together(pg, [report(wave * 100 + n) for n in range(THREADS)])
    jobs: list[Callable[[Session], object]] = [
        (lambda db, i=i: dispatch_service.resolve_incident(db, i))
        for i in opened[: THREADS // 2]
        for _ in "ab"
    ]
    jobs += [simulation.tick for _ in range(3)]
    jobs += [report(wave * 100 + 50 + n) for n in range(THREADS // 2)]
    together(pg, jobs)
    return opened


def test_every_committed_change_has_its_event_and_each_is_published_once(pg, events_on):
    _seed_units(pg)
    for wave in range(3):
        _storm(pg, wave)

    broker = _publish_and_project(pg)

    with pg() as db:
        written = db.query(OutboxDB).count()
        assert written == len(broker.events) == len({e.id for e in broker.events})
        assert db.query(OutboxDB).filter(OutboxDB.published_at.is_(None)).count() == 0
        by_type = {
            kind: sum(1 for e in broker.events if e.type == kind)
            for kind in (outbox.INCIDENT_REPORTED, outbox.UNIT_DISPATCHED, outbox.INCIDENT_RESOLVED)
        }
        assert by_type == {
            outbox.INCIDENT_REPORTED: db.query(IncidentDB).count(),
            outbox.UNIT_DISPATCHED: db.query(DispatchDB).count(),
            outbox.INCIDENT_RESOLVED: db.query(IncidentDB).filter_by(status="resolved").count(),
        }
        assert projector.differences(db) == NOTHING_WRONG
    assert check(URL)["double_dispatch"] == 0


def test_a_reset_in_the_middle_of_a_storm_leaves_the_projection_equal_to_the_tables(
    pg, events_on
):
    """Writers and a reset at the same instant: every incident that survives the reset has
    events of the new epoch, every incident that was wiped has events of the old one."""
    _seed_units(pg)
    kinds = ("fire", "medical", "police")

    def report(n: int) -> Callable[[Session], object]:
        return lambda db: dispatch_service.open_incident(
            db, kinds[n % 3], f"report {n}", 40.78 + n * 0.001, -73.97
        ).id

    for round_ in range(4):
        opened = _storm(pg, round_)
        jobs: list[Callable[[Session], object]] = [report(900 + n) for n in range(THREADS - 6)]
        jobs += [
            (lambda db, i=i: dispatch_service.resolve_incident(db, i)) for i in opened[-4:]
        ]
        jobs += [reset_system, simulation.tick]
        together(pg, jobs)

        _publish_and_project(pg)
        with pg() as db:
            assert db.get(EventEpochDB, 1).epoch == round_ + 2
            assert projector.differences(db) == NOTHING_WRONG, f"round {round_}"


def test_the_relay_is_woken_by_the_commit_and_does_not_wait_for_its_timer(
    pg, events_on, monkeypatch
):
    _seed_units(pg)
    monkeypatch.setattr(relay, "IDLE_WAIT_S", 30.0)  # only a NOTIFY can wake it in time
    broker, stop = Broker(), threading.Event()
    with pg() as db:
        url = db.get_bind().url
    runner = threading.Thread(target=relay.run, args=(stop, broker, pg, url), daemon=True)
    runner.start()
    try:
        time.sleep(0.5)  # the relay has drained nothing, connected its listener, and sleeps
        waits = []
        for n in range(5):
            with pg() as db:
                dispatch_service.open_incident(db, "fire", f"report {n}", 40.78, -73.97)
            committed = time.perf_counter()
            while len(broker.events) < 2 * (n + 1):
                assert time.perf_counter() - committed < 5, "the relay slept through a commit"
                time.sleep(0.001)
            waits.append(time.perf_counter() - committed)
        assert max(waits) < 1.0
    finally:
        stop.set()
        with pg() as db:  # one more commit wakes it so the thread can see `stop`
            outbox.join_epoch(db)
            db.commit()
        runner.join(timeout=10)
    assert not runner.is_alive()
