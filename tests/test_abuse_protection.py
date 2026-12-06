"""Protections for the public demo: per-IP rate limits, a global hourly cap, signed-in reset."""

import pytest
from starlette.requests import Request

from app.core.config import settings
from app.core.security import RateLimit, client_ip
from tests.conftest import AUTH_HEADERS

INCIDENT = {
    "type": "fire",
    "location": {"lat": 40.78, "lon": -73.97},
    "description": "Smoke on 5th Ave",
}


@pytest.fixture
def rate_limited():
    RateLimit.reset_all()
    RateLimit.enabled = True
    yield
    RateLimit.enabled = False
    RateLimit.reset_all()


def _request(headers: dict[str, str]) -> Request:
    raw = [(k.lower().encode(), v.encode()) for k, v in headers.items()]
    return Request({"type": "http", "headers": raw, "client": ("10.0.0.1", 1234)})


def test_client_ip_prefers_edge_headers():
    assert client_ip(_request({"x-real-ip": "203.0.113.7"})) == "203.0.113.7"
    assert (
        client_ip(_request({"x-forwarded-for": "198.51.100.2, 10.1.1.1"}))
        == "198.51.100.2"
    )
    assert client_ip(_request({})) == "10.0.0.1"


def test_incident_creation_is_rate_limited_per_ip(client, rate_limited):
    ip_a = {**AUTH_HEADERS, "x-real-ip": "203.0.113.10"}
    codes = [
        client.post("/incidents", json=INCIDENT, headers=ip_a).status_code
        for _ in range(7)
    ]
    assert codes[:6] == [200] * 6
    assert codes[6] == 429
    # A different visitor is not affected.
    ip_b = {**AUTH_HEADERS, "x-real-ip": "203.0.113.11"}
    assert client.post("/incidents", json=INCIDENT, headers=ip_b).status_code == 200


def test_global_hourly_cap(client, monkeypatch):
    monkeypatch.setattr(settings, "incidents_per_hour_cap", 2)
    assert (
        client.post("/incidents", json=INCIDENT, headers=AUTH_HEADERS).status_code
        == 200
    )
    assert (
        client.post("/incidents", json=INCIDENT, headers=AUTH_HEADERS).status_code
        == 200
    )
    resp = client.post("/incidents", json=INCIDENT, headers=AUTH_HEADERS)
    assert resp.status_code == 429
    assert resp.headers["retry-after"] == "600"


def test_reset_requires_signed_in_user(client, monkeypatch):
    monkeypatch.setattr(settings, "clerk_issuer", "https://example.clerk.accounts.dev")
    # The public x-api-key is no longer enough to wipe the demo.
    assert client.post("/reset", headers=AUTH_HEADERS).status_code == 401


def test_reset_works_when_auth_not_configured(client):
    # Local dev without CLERK_ISSUER keeps working.
    assert client.post("/reset").status_code == 200
