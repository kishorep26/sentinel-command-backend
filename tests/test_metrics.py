"""What the API reports about itself at /metrics."""

from prometheus_client import REGISTRY, CollectorRegistry

from app.core import runtime
from app.events import metrics as worker_metrics
from app.models.models import AgentDB
from app.services import dispatch as dispatch_service
from tests.conftest import AUTH_HEADERS

HERE = {"lat": 40.78, "lon": -73.97}


def _value(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


def _report(client) -> int:
    resp = client.post(
        "/incidents",
        json={"type": "fire", "location": HERE, "description": "smoke"},
        headers=AUTH_HEADERS,
    )
    assert resp.status_code == 200, resp.text
    return resp.json()[0]["id"]


def test_requests_are_counted_by_route_template_not_by_path(client):
    resolve = {"method": "PUT", "route": "/incidents/{incident_id}/resolve", "status": "200"}
    before = _value("sentinel_http_requests_total", **resolve)
    timed = _value(
        "sentinel_http_request_duration_seconds_count", method="POST", route="/incidents"
    )

    for _ in range(3):
        client.put(f"/incidents/{_report(client)}/resolve", headers=AUTH_HEADERS)
    client.get("/no/such/page")
    client.get("/another/missing/page")

    assert _value("sentinel_http_requests_total", **resolve) == before + 3
    assert (
        _value("sentinel_http_request_duration_seconds_count", method="POST", route="/incidents")
        == timed + 3
    )
    text = client.get("/metrics").text
    assert 'route="unmatched",status="404"' in text
    assert "/no/such/page" not in text and "/incidents/1/" not in text


def test_dispatch_decisions_and_lost_claims_are_counted(client, db, monkeypatch):
    optimal = _value("sentinel_dispatches_total", reason="OPTIMAL")
    reserve = _value("sentinel_dispatches_total", reason="RESERVE_ACTIVATION")
    lost = _value("sentinel_claims_lost_total")

    _report(client)
    monkeypatch.setattr(dispatch_service, "_claim", lambda *_a, **_k: False)
    monkeypatch.setattr(dispatch_service, "CLAIM_PAUSE_S", 0)
    _report(client)  # every free unit is "taken": three looks at them, then a reserve

    free = db.query(AgentDB).filter_by(type="fire", status="available").count()
    assert _value("sentinel_dispatches_total", reason="OPTIMAL") == optimal + 1
    assert _value("sentinel_dispatches_total", reason="RESERVE_ACTIVATION") == reserve + 1
    assert _value("sentinel_claims_lost_total") == lost + free * dispatch_service.CLAIM_ROUNDS


def test_the_simulation_reports_who_ran_the_tick(client, db):
    from app.services import simulation

    ran, skipped = _value("sentinel_ticks_total", ran="yes"), _value("sentinel_ticks_total", ran="no")
    assert simulation.tick_if_due(db, 30) is True
    assert simulation.tick_if_due(db, 30) is False
    assert _value("sentinel_ticks_total", ran="yes") == ran + 1
    assert _value("sentinel_ticks_total", ran="no") == skipped + 1
    assert _value("sentinel_tick_duration_seconds_count") >= 1


def test_metrics_are_not_served_from_a_serverless_instance(client, monkeypatch):
    assert client.get("/metrics").status_code == 200
    monkeypatch.setattr(runtime, "IS_SERVERLESS", True)
    assert client.get("/metrics").status_code == 404


def test_the_relay_and_the_projector_serve_only_their_own_metrics():
    """They import the API's modules, so the default registry holds the API's metrics at
    zero. Served from the workers, those made "no simulation tick for 5 minutes" fire for
    the relay and the projector on a healthy system."""
    relay, projector = CollectorRegistry(), CollectorRegistry()
    worker_metrics.RelayMetrics(relay).published(3, waiting=0, oldest_seconds=0.0)
    worker_metrics.ProjectorMetrics(projector).handled(applied=3, dead=0, delays=[0.01])

    assert {family.name for family in relay.collect()} == {
        "sentinel_outbox_published",
        "sentinel_outbox_publish_failures",
        "sentinel_outbox_waiting",
        "sentinel_outbox_oldest_waiting_seconds",
    }
    assert {family.name for family in projector.collect()} == {
        "sentinel_projector_events",
        "sentinel_projector_lag",
        "sentinel_projector_delay_seconds",
    }
    assert relay.get_sample_value("sentinel_outbox_published_total") == 3
    dead = {"result": "dead_letter"}
    assert projector.get_sample_value("sentinel_projector_events_total", dead) == 0
    assert REGISTRY.get_sample_value("sentinel_outbox_published_total") is None
