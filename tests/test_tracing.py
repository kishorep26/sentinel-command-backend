"""One trace from the HTTP request, through the outbox and the relay, to the projector."""

import json

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from sqlalchemy import text

from app.core import telemetry
from app.core.config import settings
from app.events import consumer, relay
from app.events.projector import Event
from app.models.models import IncidentFactDB, OutboxDB
from tests.conftest import _TEST_ENGINE, AUTH_HEADERS, _TestSession

HERE = {"lat": 40.78, "lon": -73.97}


@pytest.fixture
def spans(monkeypatch):
    """Tracing on, collecting spans in memory. Listed before `client` so the app is traced."""
    monkeypatch.setattr(settings, "events_enabled", True)
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    telemetry.setup("test", provider=provider)
    yield exporter
    telemetry.shutdown()


class Broker:
    def __init__(self) -> None:
        self.events: list[Event] = []

    def publish(self, events: list[Event]) -> None:
        self.events.extend(events)


class Letters:
    def send(self, record, reason: str) -> None:
        raise AssertionError(reason)


def _trace_id(traceparent: str) -> str:
    return traceparent.split("-")[1]


def test_a_report_can_be_followed_from_the_request_to_the_projection(spans, client, db):
    resp = client.post(
        "/incidents",
        json={"type": "fire", "location": HERE, "description": "smoke"},
        headers={**AUTH_HEADERS, "traceparent": "00-" + "ab" * 16 + "-" + "cd" * 8 + "-01"},
    )
    assert resp.status_code == 200, resp.text

    # The API: the events carry the trace the request arrived with.
    rows = db.query(OutboxDB).order_by(OutboxDB.id).all()
    assert [_trace_id(row.traceparent) for row in rows] == ["ab" * 16] * 2

    # The relay continues it, and the projector continues the relay.
    broker = Broker()
    assert relay.drain_once(db, broker) == 2
    records = [
        consumer.Record(0, n, e.key.encode(), json.dumps(e.to_wire()).encode())
        for n, e in enumerate(broker.events)
    ]
    consumer.handle(_TestSession, records, Letters())
    assert db.query(IncidentFactDB).count() == 1

    finished = {span.name: span for span in spans.get_finished_spans()}
    names = set(finished)
    assert {
        "POST /incidents",
        "dispatch",
        "relay.publish incident.reported",
        "relay.publish unit.dispatched",
        "projector.apply incident.reported",
        "projector.apply unit.dispatched",
    } <= names
    assert {f"{s.context.trace_id:032x}" for s in finished.values()} == {"ab" * 16}

    def parent_of(name: str) -> int:
        return finished[name].parent.span_id

    request = finished["POST /incidents"].context.span_id
    assert parent_of("dispatch") == request
    assert parent_of("relay.publish incident.reported") == request
    assert parent_of("projector.apply incident.reported") == (
        finished["relay.publish incident.reported"].context.span_id
    )
    assert finished["dispatch"].attributes["incident_type"] == "fire"
    assert finished["relay.publish unit.dispatched"].attributes["waited_ms"] >= 0


def test_a_failed_publish_is_recorded_on_the_spans(spans, client, db):
    client.post(
        "/incidents",
        json={"type": "fire", "location": HERE, "description": "smoke"},
        headers=AUTH_HEADERS,
    )

    class Down:
        def publish(self, _events) -> None:
            raise relay.PublishFailed("broker is down")

    with pytest.raises(relay.PublishFailed):
        relay.drain_once(db, Down())
    failed = [s for s in spans.get_finished_spans() if s.name.startswith("relay.publish")]
    assert len(failed) == 2 and all(not s.status.is_ok for s in failed)


def test_tracing_off_costs_nothing_and_changes_nothing(client, db, monkeypatch):
    monkeypatch.setattr(settings, "events_enabled", True)
    assert not telemetry.enabled()
    with telemetry.span("anything", incident_id=1) as span:
        assert span is None
    assert telemetry.start("anything").traceparent is None
    client.post(
        "/incidents",
        json={"type": "fire", "location": HERE, "description": "smoke"},
        headers=AUTH_HEADERS,
    )
    assert [row.traceparent for row in db.query(OutboxDB)] == [None, None]
    broker = Broker()
    relay.drain_once(db, broker)
    assert all("traceparent" not in e.to_wire() for e in broker.events)


def test_database_statements_join_the_trace(db):
    """The SQLAlchemy instrumentation itself, which the `spans` fixture leaves out.

    It wraps create_async_engine, so it imports sqlalchemy.ext.asyncio, which needs greenlet.
    Without greenlet installed, turning tracing on stopped the API and the projector at
    startup; that showed up the first time the containers ran with a trace endpoint set.
    """
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    assert telemetry.setup("test", engine=_TEST_ENGINE, provider=provider)
    try:
        with telemetry.span("dispatch"):
            db.execute(text("select 1"))
    finally:
        telemetry.shutdown()

    finished = exporter.get_finished_spans()
    (dispatch,) = [s for s in finished if s.name == "dispatch"]
    (statement,) = [s for s in finished if s.attributes.get("db.statement") == "select 1"]
    assert statement.parent.span_id == dispatch.context.span_id

    exporter.clear()
    db.execute(text("select 1"))
    assert exporter.get_finished_spans() == ()  # shutdown took the instrumentation off again
