"""Prometheus metrics for the API process.

    sentinel_http_requests_total{method,route,status}
    sentinel_http_request_duration_seconds{method,route}
    sentinel_dispatches_total{reason}        OPTIMAL | STRESSED_ASSIGNMENT | RESERVE_ACTIVATION | MANUAL
    sentinel_claims_lost_total               a ranked unit was taken or locked by someone else
    sentinel_ticks_total{ran}                offers to advance the simulation; one caller runs it
    sentinel_tick_duration_seconds
    sentinel_db_pool_in_use                  connections checked out of the pool
    sentinel_db_pool_capacity                the most the pool will hand out
    sentinel_ws_clients                      WebSocket clients connected to this process
    sentinel_events_written_total{type}      events added to the outbox

`route` is the route template (`/incidents/{incident_id}/resolve`), never the raw path, so the
number of series stays fixed. With several Uvicorn workers set PROMETHEUS_MULTIPROC_DIR to an
empty directory: each worker then writes its samples there and any worker can answer a
scrape for all of them. Without it a scrape sees only the worker that answered.
"""

import os

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    multiprocess,
)

HTTP_REQUESTS = Counter(
    "sentinel_http_requests", "HTTP requests answered", ["method", "route", "status"]
)
HTTP_DURATION = Histogram(
    "sentinel_http_request_duration_seconds",
    "Time to answer an HTTP request",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
DISPATCHES = Counter("sentinel_dispatches", "Units sent to incidents", ["reason"])
CLAIMS_LOST = Counter(
    "sentinel_claims_lost", "Ranked units that were taken or locked by someone else"
)
TICKS = Counter("sentinel_ticks", "Offers to advance the simulation", ["ran"])
for _ran in ("yes", "no"):
    TICKS.labels(_ran)  # exists at 0, so "no tick has run" can be alerted on
TICK_DURATION = Histogram(
    "sentinel_tick_duration_seconds",
    "Time one simulation step took",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
DB_POOL_IN_USE = Gauge(
    "sentinel_db_pool_in_use",
    "Connections checked out of the pool",
    multiprocess_mode="livesum",
)
DB_POOL_CAPACITY = Gauge(
    "sentinel_db_pool_capacity",
    "The most connections the pool will hand out",
    multiprocess_mode="livesum",
)
WS_CLIENTS = Gauge(
    "sentinel_ws_clients", "WebSocket clients connected", multiprocess_mode="livesum"
)
EVENTS_WRITTEN = Counter("sentinel_events_written", "Events added to the outbox", ["type"])


def watch_pool(engine) -> None:
    """Count connections as they leave and return to the pool.

    Counted from the pool's own events, not read at scrape time: with several workers the
    scrape is answered by one of them, which cannot look into the others' pools.
    """
    from sqlalchemy import event

    size = getattr(engine.pool, "size", None)
    if size is not None:  # a queue pool: the fixed size plus what it may open on top
        DB_POOL_CAPACITY.set(size() + max(getattr(engine.pool, "_max_overflow", 0), 0))
    event.listen(engine, "checkout", lambda *_: DB_POOL_IN_USE.inc())
    event.listen(engine, "checkin", lambda *_: DB_POOL_IN_USE.dec())


def render() -> tuple[bytes, str]:
    """The exposition text and its content type, for all workers when the directory is set."""
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)
        return generate_latest(registry), CONTENT_TYPE_LATEST
    return generate_latest(), CONTENT_TYPE_LATEST
