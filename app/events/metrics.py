"""Prometheus metrics for the relay and the projector, each served on its own port.

    sentinel_outbox_published_total            events the broker acknowledged
    sentinel_outbox_publish_failures_total     batches that had to be retried
    sentinel_outbox_waiting                    events not yet published
    sentinel_outbox_oldest_waiting_seconds     age of the oldest of them
    sentinel_projector_events_total{result}    applied | dead_letter
    sentinel_projector_lag{partition}          events in the topic not yet applied
    sentinel_projector_delay_seconds           from the change being committed to it being applied

Each process serves a registry of its own, holding these and the usual process figures (CPU,
memory, open files). Both import the API's modules, so the default registry also holds the
API's metrics, all at zero. Serving that made an alert meant for the API ("no simulation
tick for 5 minutes") fire for the relay and the projector on a healthy system.
"""

import os

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    ProcessCollector,
    start_http_server,
)


def _serve(registry: CollectorRegistry, default_port: int) -> None:
    port = int(os.environ.get("METRICS_PORT") or default_port)
    if port:
        ProcessCollector(registry=registry)
        start_http_server(port, registry=registry)


class RelayMetrics:
    def __init__(self, registry: CollectorRegistry) -> None:
        self._published = Counter(
            "sentinel_outbox_published", "Events acknowledged by the broker", registry=registry
        )
        self._failures = Counter(
            "sentinel_outbox_publish_failures", "Batches that were retried", registry=registry
        )
        self._waiting = Gauge(
            "sentinel_outbox_waiting", "Events not yet published", registry=registry
        )
        self._oldest = Gauge(
            "sentinel_outbox_oldest_waiting_seconds",
            "Age of the oldest unpublished event",
            registry=registry,
        )

    def published(self, count: int, waiting: int, oldest_seconds: float) -> None:
        self._published.inc(count)
        self._waiting.set(waiting)
        self._oldest.set(oldest_seconds)

    def failed(self, backlog: tuple[int, float] | None) -> None:
        self._failures.inc()
        if backlog is not None:
            waiting, oldest_seconds = backlog
            self._waiting.set(waiting)
            self._oldest.set(oldest_seconds)


class ProjectorMetrics:
    def __init__(self, registry: CollectorRegistry) -> None:
        self._events = Counter(
            "sentinel_projector_events", "Events handled", ["result"], registry=registry
        )
        for result in ("applied", "dead_letter"):
            self._events.labels(result)  # exists at 0, so the first dead letter is an increase
        self._lag = Gauge(
            "sentinel_projector_lag", "Events not yet applied", ["partition"], registry=registry
        )
        self._delay = Histogram(
            "sentinel_projector_delay_seconds",
            "From the change being committed to its event being applied",
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
            registry=registry,
        )

    def handled(self, applied: int, dead: int, delays: list[float]) -> None:
        self._events.labels("applied").inc(applied)
        self._events.labels("dead_letter").inc(dead)
        for seconds in delays:
            self._delay.observe(max(seconds, 0.0))

    def lag(self, partition: int, events: int) -> None:
        self._lag.labels(str(partition)).set(max(events, 0))


def relay() -> RelayMetrics:
    registry = CollectorRegistry()
    _serve(registry, 9101)
    return RelayMetrics(registry)


def projector() -> ProjectorMetrics:
    registry = CollectorRegistry()
    _serve(registry, 9102)
    return ProjectorMetrics(registry)
