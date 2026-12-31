"""Times leave the API with a UTC offset.

The tables store the server's local time without a zone. A browser reads a zoneless time in
its own zone, so the dashboard showed every time shifted by the visitor's distance from the
server (seven hours for a visitor in Arizona looking at a server on UTC).
"""

from datetime import datetime

from app.models.models import AgentDB, IncidentHistoryDB
from app.schemas.schemas import with_offset
from app.websocket.manager import ConnectionManager
from tests.conftest import AUTH_HEADERS


def _seed(db) -> None:
    db.add(
        AgentDB(
            name="Test Fire 1", type="fire", icon="F", status="available",
            lat=40.78, lon=-73.97, fuel=100.0, stress=0.0, role="standard",
        )
    )
    db.commit()


def _report(client) -> None:
    resp = client.post(
        "/incidents",
        headers=AUTH_HEADERS,
        json={
            "type": "fire",
            "location": {"lat": 40.78, "lon": -73.97},
            "description": "Building on fire",
        },
    )
    assert resp.status_code == 200


def _is_the_same_instant(sent: str, stored: datetime) -> bool:
    parsed = datetime.fromisoformat(sent)
    return parsed.utcoffset() is not None and parsed == stored.astimezone()


def test_a_time_without_a_zone_gets_the_servers_offset() -> None:
    stored = datetime(2026, 12, 31, 21, 43, 10)
    sent = with_offset(stored)
    assert sent.utcoffset() is not None
    assert sent.replace(tzinfo=None) == stored
    assert with_offset(sent) is sent  # a time that has a zone is left alone


def test_http_responses_carry_the_offset(client, db) -> None:
    _seed(db)
    _report(client)
    stored = db.query(IncidentHistoryDB).order_by(IncidentHistoryDB.id).first()
    history = client.get("/incident-history").json()
    entry = next(e for e in history if e["id"] == stored.id)
    assert _is_the_same_instant(entry["timestamp"], stored.timestamp)
    incident = client.get("/incidents").json()[0]
    assert datetime.fromisoformat(incident["timestamp"]).utcoffset() is not None
    agent = client.get("/agents").json()[0]
    assert datetime.fromisoformat(agent["updated_at"]).utcoffset() is not None


def test_the_live_feed_carries_the_offset(client, db) -> None:
    _seed(db)
    _report(client)
    state = ConnectionManager.snapshot(db)
    assert datetime.fromisoformat(state["incidents"][0]["timestamp"]).utcoffset() is not None
    assert datetime.fromisoformat(state["agents"][0]["updated_at"]).utcoffset() is not None
    assert datetime.fromisoformat(state["history"][0]["timestamp"]).utcoffset() is not None
