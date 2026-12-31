"""Prometheus metrics for the relay and the projector, each served on its own port.

    sentinel_outbox_published_total            events the broker acknowledged
    sentinel_outbox_publish_failures_total     batches that had to be retried
    sentinel_outbox_waiting                    events not yet published
    sentinel_outbox_oldest_waiting_seconds     age of the oldest of them
    sentinel_projector_events_total{result}    applied | dead_letter
    sentinel_projector_lag{partition}          events in the topic not yet applied
    sentinel_projector_delay_seconds           from the change being committed to it being applied
"""

import os

from prometheus_client import Counter, Gauge, Histogram, start_http_server


def _serve(default_port: int) -> None:
    port = int(os.environ.get("METRICS_PORT") or default_port)
    if port:
        start_http_server(port)


class RelayMetrics:
    def __init__(self) -> None:
        self._published = Counter("sentinel_outbox_published", "Events acknowledged by the broker")
        self._failures = Counter("sentinel_outbox_publish_failures", "Batches that were retried")
        self._waiting = Gauge("sentinel_outbox_waiting", "Events not yet published")
        self._oldest = Gauge(
            "sentinel_outbox_oldest_waiting_seconds", "Age of the oldest unpublished event"
        )

    def published(self, count: int, waiting: int, oldest_seconds: float) -> None:
        self._published.inc(count)
        self._waiting.set(waiting)
        self._oldest.set(oldest_seconds)

    def failed(self) -> None:
        self._failures.inc()


class ProjectorMetrics:
    def __init__(self) -> None:
        self._events = Counter("sentinel_projector_events", "Events handled", ["result"])
        for result in ("applied", "dead_letter"):
            self._events.labels(result)  # exists at 0, so the first dead letter is an increase
        self._lag = Gauge("sentinel_projector_lag", "Events not yet applied", ["partition"])
        self._delay = Histogram(
            "sentinel_projector_delay_seconds",
            "From the change being committed to its event being applied",
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
        )

    def handled(self, applied: int, dead: int, delays: list[float]) -> None:
        self._events.labels("applied").inc(applied)
        self._events.labels("dead_letter").inc(dead)
        for seconds in delays:
            self._delay.observe(max(seconds, 0.0))

    def lag(self, partition: int, events: int) -> None:
        self._lag.labels(str(partition)).set(max(events, 0))


def relay() -> RelayMetrics:
    _serve(9101)
    return RelayMetrics()


def projector() -> ProjectorMetrics:
    _serve(9102)
    return ProjectorMetrics()
