"""The event pipeline without a broker: what is written, what is published, what is applied.

Every hop is at-least-once, so these tests are mostly about the other end of that bargain:
an event exists exactly when its change was committed, and applying events gives the same
projection whatever the order and however often they arrive. `loadtest/pipeline.py` checks
the same things against a real Kafka while processes are being killed.
"""

import json
import random
import threading
from datetime import datetime, timedelta

import pytest
from prometheus_client import CollectorRegistry
from sqlalchemy.exc import DataError, OperationalError

from app.core.config import settings
from app.events import consumer, outbox, projector, relay
from app.events import metrics as worker_metrics
from app.events.projector import Event, MalformedEvent
from app.models.models import (
    AgentDB,
    EventEpochDB,
    IncidentDB,
    IncidentFactDB,
    OutboxDB,
)
from app.services import dispatch as dispatch_service
from app.services import simulation
from tests.conftest import _TEST_ENGINE, AUTH_HEADERS, _TestSession

HERE = {"lat": 40.78, "lon": -73.97}


@pytest.fixture
def events_on(monkeypatch):
    monkeypatch.setattr(settings, "events_enabled", True)


def _report(client, kind: str = "fire") -> int:
    resp = client.post(
        "/incidents",
        json={"type": kind, "location": HERE, "description": f"a {kind} report"},
        headers=AUTH_HEADERS,
    )
    assert resp.status_code == 200, resp.text
    [incident] = resp.json()
    return incident["id"]


def _resolve(client, incident_id: int) -> None:
    resp = client.put(f"/incidents/{incident_id}/resolve", headers=AUTH_HEADERS)
    assert resp.status_code == 200, resp.text


def _events(db) -> list[Event]:
    return [Event.from_outbox(row) for row in db.query(OutboxDB).order_by(OutboxDB.id)]


def _facts(db) -> list[tuple]:
    db.expire_all()
    return [
        (
            f.epoch,
            f.incident_id,
            f.type,
            f.reported_at,
            f.unit_id,
            f.distance_km,
            f.reason,
            f.dispatched_at,
            f.resolved_at,
            f.resolved_how,
        )
        for f in db.query(IncidentFactDB).order_by(IncidentFactDB.epoch, IncidentFactDB.incident_id)
    ]


def _project(db, events: list[Event]) -> list[tuple]:
    db.query(IncidentFactDB).delete()
    for event in events:
        projector.apply(db, event)
    db.commit()
    return _facts(db)


def _reported_without_a_unit(db, kind: str, **fields) -> int:
    incident = IncidentDB(type=kind, status="active", description="no unit yet", **HERE, **fields)
    db.add(incident)
    db.flush()
    outbox.emit(db, outbox.INCIDENT_REPORTED, incident.id, {"type": kind, **HERE})
    db.commit()
    return incident.id


def _busy_day(client, db) -> None:
    """Reports of every type, reserves, resolves, a manual assignment and a stale close."""
    first = [_report(client, kind) for kind in ("fire", "medical", "crime", "fire", "fire")]
    _resolve(client, first[0])
    _resolve(client, first[0])  # a repeat changes nothing and says nothing
    _resolve(client, first[3])
    unassigned = _reported_without_a_unit(db, "medical")
    _reported_without_a_unit(db, "police", timestamp=datetime.now() - timedelta(hours=3))
    resp = client.post(f"/assign-agent?incident_id={unassigned}", headers=AUTH_HEADERS)
    assert resp.status_code == 200, resp.text
    simulation.tick(db)  # closes the forgotten one
    _report(client, "accident")


# ── Written with the change ───────────────────────────────────────────────────


def test_a_change_and_its_events_are_one_transaction(client, db, events_on):
    incident_id = _report(client)
    _resolve(client, incident_id)
    _resolve(client, incident_id)

    events = _events(db)
    assert [(e.type, e.key, e.epoch) for e in events] == [
        (outbox.INCIDENT_REPORTED, str(incident_id), 1),
        (outbox.UNIT_DISPATCHED, str(incident_id), 1),
        (outbox.INCIDENT_RESOLVED, str(incident_id), 1),
    ]
    assert events[0].data == {"incident_id": incident_id, "type": "fire", **HERE}
    unit = db.get(IncidentDB, incident_id).assigned_agent_id
    assert events[1].data["unit_id"] == unit and events[1].data["reason"] == "OPTIMAL"
    assert events[2].data == {"incident_id": incident_id, "how": "resolved", "unit_id": unit}


def test_a_change_that_is_rolled_back_leaves_no_event(client, db, events_on, monkeypatch):
    def unit_claim_fails(*_args, **_kwargs):
        raise OperationalError("UPDATE agents", {}, Exception("connection lost"))

    monkeypatch.setattr(dispatch_service, "_claim", unit_claim_fails)
    resp = client.post(
        "/incidents",
        json={"type": "fire", "location": HERE, "description": "smoke"},
        headers=AUTH_HEADERS,
    )
    assert resp.status_code == 500
    assert db.query(IncidentDB).count() == 0
    assert db.query(OutboxDB).count() == 0  # the "reported" event went with its incident


def test_nothing_is_written_while_the_pipeline_is_off(client, db):
    _resolve(client, _report(client))
    assert db.query(OutboxDB).count() == 0


# ── Applied any number of times, in any order ─────────────────────────────────


def test_the_projection_matches_the_tables_the_requests_wrote(client, db, events_on):
    _busy_day(client, db)
    facts = _project(db, _events(db))

    assert projector.differences(db) == {
        "missing": [],
        "unknown": [],
        "type": [],
        "dispatch": [],
        "resolved": [],
    }
    assert len(facts) == db.query(IncidentDB).count() == 8
    assert sorted(f[9] for f in facts if f[9]) == ["resolved", "resolved", "stale"]
    assert [f[6] for f in facts].count("MANUAL") == 1


def test_duplicates_and_reordering_cannot_change_the_projection(client, db, events_on):
    _busy_day(client, db)
    events = _events(db)
    once_in_order = _project(db, events)

    for seed in range(25):
        shuffled = events * random.Random(seed).choice([2, 3])
        random.Random(seed).shuffle(shuffled)
        assert _project(db, shuffled) == once_in_order, f"seed {seed}"


def test_the_comparison_notices_a_projection_that_is_wrong(client, db, events_on):
    _busy_day(client, db)
    events = _events(db)
    lost = next(e for e in events if e.type == outbox.INCIDENT_RESOLVED)
    _project(db, [e for e in events if e is not lost])

    wrong = projector.differences(db)
    assert wrong["resolved"] == [lost.data["incident_id"]]
    assert wrong["missing"] == wrong["unknown"] == wrong["dispatch"] == []


# ── Reset ─────────────────────────────────────────────────────────────────────


def test_events_still_on_their_way_cannot_touch_the_data_after_a_reset(client, db, events_on):
    before = [_report(client), _report(client, "medical")]
    old_events = _events(db)
    assert client.post("/reset").status_code == 200
    survivor = _report(client, "crime")

    events = _events(db)
    assert db.get(EventEpochDB, 1).epoch == 2
    assert [e.type for e in events if e.epoch == 2] == [
        outbox.SYSTEM_RESET,
        outbox.INCIDENT_REPORTED,
        outbox.UNIT_DISPATCHED,
    ]
    # The old events arrive last, as they would from a relay that was behind.
    _project(db, [e for e in events if e.epoch == 2] + old_events)

    current = db.scalars(projector.current_facts(db)).all()
    assert [f.incident_id for f in current] == [survivor]
    assert projector.differences(db)["unknown"] == projector.differences(db)["missing"] == []
    assert db.query(IncidentFactDB).filter(IncidentFactDB.epoch == 1).count() == len(before)
    assert projector.prune_old_epochs(db) == len(before)


def test_the_reset_event_clears_what_is_left_of_older_epochs(client, db, events_on):
    _report(client)
    _project(db, _events(db))
    assert client.post("/reset").status_code == 200

    [reset] = [e for e in _events(db) if e.type == outbox.SYSTEM_RESET]
    projector.apply(db, reset)
    projector.apply(db, reset)
    db.commit()
    assert db.query(IncidentFactDB).count() == 0


# ── Relay ─────────────────────────────────────────────────────────────────────


class Broker:
    def __init__(self, down: bool = False) -> None:
        self.down = down
        self.batches: list[list[int]] = []

    def publish(self, events: list[Event]) -> None:
        if self.down:
            raise relay.PublishFailed("broker is down")
        self.batches.append([e.id for e in events])


def test_the_relay_marks_events_only_after_the_broker_has_them(client, db, events_on):
    for _ in range(3):
        _report(client)
    ids = [e.id for e in _events(db)]
    broker = Broker(down=True)

    with pytest.raises(relay.PublishFailed):
        relay.drain_once(db, broker)
    assert relay.backlog(db)[0] == 6  # nothing was lost, nothing was marked

    broker.down = False
    assert relay.drain_once(db, broker, batch=4) == 4
    assert relay.drain_once(db, broker, batch=4) == 2
    assert relay.drain_once(db, broker, batch=4) == 0
    assert broker.batches == [ids[:4], ids[4:]]  # oldest first, each once
    assert relay.backlog(db) == (0, 0.0)


def test_a_relay_that_dies_after_publishing_publishes_the_batch_again(
    client, db, events_on, monkeypatch
):
    _report(client)
    broker = Broker()
    real_commit = db.commit

    def die_before_marking():
        raise KeyboardInterrupt  # the process is gone between the broker's ack and the commit

    monkeypatch.setattr(db, "commit", die_before_marking)
    with pytest.raises(KeyboardInterrupt):
        relay.drain_once(db, broker)
    monkeypatch.setattr(db, "commit", real_commit)

    assert relay.drain_once(db, broker) == 2
    assert broker.batches[0] == broker.batches[1]  # delivered twice, which apply() absorbs
    assert _project(db, _events(db) * 2) == _project(db, _events(db))


def test_a_broker_that_is_down_shows_as_a_backlog(client, db, events_on):
    """The backlog is what the stuck-events alert reads. It used to be reported only after
    a batch that worked, so it stayed at zero for exactly as long as the broker was down."""
    for _ in range(2):
        _report(client)
    stop = threading.Event()

    class Down:
        def publish(self, _events) -> None:
            stop.set()  # one failed batch is enough
            raise relay.PublishFailed("broker is down")

    registry = CollectorRegistry()
    metrics = worker_metrics.RelayMetrics(registry)
    relay.run(stop, Down(), _TestSession, _TEST_ENGINE.url, metrics)

    assert registry.get_sample_value("sentinel_outbox_publish_failures_total") == 1
    assert registry.get_sample_value("sentinel_outbox_waiting") == 4
    assert registry.get_sample_value("sentinel_outbox_oldest_waiting_seconds") > 0
    assert relay.backlog(db)[0] == 4  # and nothing was marked as published


def test_published_events_are_forgotten_after_a_day(client, db, events_on):
    _report(client)
    relay.drain_once(db, Broker())
    assert relay.prune(db) == 0
    db.query(OutboxDB).update({OutboxDB.published_at: outbox.utcnow() - timedelta(hours=25)})
    db.commit()
    assert relay.prune(db) == 2


# ── Projector process ─────────────────────────────────────────────────────────


class Letters:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str]] = []

    def send(self, record: consumer.Record, reason: str) -> None:
        self.sent.append((record.offset, reason))


def _records(events: list[Event]) -> list[consumer.Record]:
    return [
        consumer.Record(0, offset, e.key.encode(), json.dumps(e.to_wire()).encode())
        for offset, e in enumerate(events)
    ]


def test_events_survive_the_trip_through_the_wire_format(client, db, events_on):
    _busy_day(client, db)
    events = _events(db)
    in_order = _project(db, events)
    db.query(IncidentFactDB).delete()
    db.commit()

    outcome = consumer.handle(_TestSession, _records(events), Letters())
    assert (outcome.applied, outcome.dead) == (len(events), 0)
    assert all(0 <= delay < 60 for delay in outcome.delays)
    assert _facts(db) == in_order


def test_one_event_that_can_never_be_applied_does_not_stop_the_others(client, db, events_on):
    _report(client)
    good = _records(_events(db))
    reported = json.loads(good[0].value)
    bad = [
        consumer.Record(0, 10, b"1", b"\xff not json"),
        consumer.Record(0, 11, b"1", json.dumps({**reported, "type": "incident.exploded"}).encode()),
        consumer.Record(0, 12, b"1", json.dumps({**reported, "data": {"incident_id": 7}}).encode()),
        consumer.Record(0, 13, b"1", json.dumps({"id": 1}).encode()),
        consumer.Record(0, 14, b"1", None),
    ]
    letters = Letters()

    outcome = consumer.handle(_TestSession, [bad[0], good[0], *bad[1:], good[1]], letters)

    assert (outcome.applied, outcome.dead) == (2, 5)
    assert sorted(offset for offset, _ in letters.sent) == [10, 11, 12, 13, 14]
    reasons = dict(letters.sent)
    assert "not JSON" in reasons[10] and "unknown event type" in reasons[11]
    assert "KeyError('type')" in reasons[12] and "not an event" in reasons[13]
    assert projector.differences(db)["missing"] == []


def test_an_event_the_database_refuses_is_set_aside_and_the_batch_is_kept(
    client, db, events_on, monkeypatch
):
    _report(client)
    _report(client, "medical")
    events = _events(db)
    refused = events[2]
    real_apply = projector.apply

    def apply(session, event):
        if event.id == refused.id:
            raise DataError("INSERT", {}, Exception("integer out of range"))
        real_apply(session, event)

    monkeypatch.setattr(consumer, "apply", apply)
    letters = Letters()
    outcome = consumer.handle(_TestSession, _records(events), letters)

    assert (outcome.applied, outcome.dead) == (3, 1)
    assert [offset for offset, _ in letters.sent] == [2]
    assert "integer out of range" in letters.sent[0][1]
    assert db.query(IncidentFactDB).count() == 2


def test_an_unreachable_database_skips_nothing(client, db, events_on, monkeypatch):
    _report(client)
    events = _events(db)

    def apply(_session, _event):
        raise OperationalError("INSERT", {}, Exception("server closed the connection"))

    monkeypatch.setattr(consumer, "apply", apply)
    letters = Letters()
    with pytest.raises(OperationalError):
        consumer.handle(_TestSession, _records(events), letters)
    assert letters.sent == [] and db.query(IncidentFactDB).count() == 0


def test_malformed_events_are_named_as_such():
    with pytest.raises(MalformedEvent):
        Event.from_wire(["not", "an", "object"])
    with pytest.raises(MalformedEvent):
        Event.from_wire({"id": 1, "epoch": 1, "key": "1", "type": "x", "occurred_at": 5, "data": {}})


# ── Reading the projection ────────────────────────────────────────────────────


def test_operations_are_read_from_the_projection(client, db, events_on):
    _busy_day(client, db)
    assert client.get("/analytics/operations").json()["by_type"] == []  # nothing applied yet
    _project(db, _events(db))

    body = client.get("/analytics/operations").json()
    by_type = {row["type"]: row for row in body["by_type"]}
    assert {k: (v["reported"], v["resolved"], v["open"]) for k, v in by_type.items()} == {
        "fire": (3, 2, 1),
        "medical": (2, 0, 2),
        "police": (3, 1, 2),
    }
    assert by_type["fire"]["dispatched"] == 3 and by_type["fire"]["mean_dispatch_km"] >= 0
    assert by_type["fire"]["median_seconds_to_resolve"] >= 0
    assert by_type["medical"]["median_seconds_to_resolve"] is None
    assert sum(hour["reported"] for hour in body["per_hour"]) == 8
    assert sum(hour["resolved"] for hour in body["per_hour"]) == 3
    assert body["events_waiting"] == db.query(OutboxDB).count()


def test_operations_say_so_when_the_pipeline_is_off(client):
    resp = client.get("/analytics/operations")
    assert resp.status_code == 404 and "not enabled" in resp.json()["detail"]


def test_units_keep_their_counters_when_events_are_on(client, db, events_on):
    """The epoch lock and the event rows must not change what dispatch itself does."""
    first = _report(client)
    _resolve(client, first)
    unit = db.get(AgentDB, db.get(IncidentDB, first).assigned_agent_id)
    db.refresh(unit)
    assert (unit.status, unit.total_responses, unit.successful_responses) == ("available", 1, 1)
