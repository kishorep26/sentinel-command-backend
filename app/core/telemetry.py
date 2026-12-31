"""OpenTelemetry tracing. Off unless OTEL_EXPORTER_OTLP_ENDPOINT is set.

One trace follows a report through three processes:

    POST /incidents                          API
      dispatch                               API
        SELECT ... FOR UPDATE SKIP LOCKED    API  (SQLAlchemy)
      relay.publish incident.reported        relay      parent: the outbox row's traceparent
        projector.apply incident.reported    projector  parent: the event's traceparent

The gap between the request's span and `relay.publish`, and between that and
`projector.apply`, is the time the event waited at each hop.

The OpenTelemetry SDK, exporter and instrumentation packages are imported only when tracing
is turned on, so a deployment that does not trace (the serverless demo) does not need them
installed. (FastAPI itself depends on the small `opentelemetry-api` package.)
"""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from loguru import logger

_tracer: Any = None
_propagator: Any = None
_provider: Any = None
_sqlalchemy: Any = None


def enabled() -> bool:
    return _tracer is not None


def setup(service: str, *, engine=None, provider=None) -> bool:
    """Turn tracing on for this process. Returns False when no endpoint is configured.

    `provider` is for tests, which collect spans in memory instead of exporting them.
    """
    global _tracer, _propagator, _provider, _sqlalchemy
    if enabled():
        return True
    if provider is None:
        if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
            return False
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
            OTLPSpanExporter,
        )
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        provider = TracerProvider(resource=Resource.create({"service.name": service}))
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    from opentelemetry.trace.propagation.tracecontext import (
        TraceContextTextMapPropagator,
    )

    _provider = provider
    _tracer = provider.get_tracer("sentinel")
    _propagator = TraceContextTextMapPropagator()
    if engine is not None:
        from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor

        _sqlalchemy = SQLAlchemyInstrumentor()
        _sqlalchemy.instrument(engine=engine, tracer_provider=provider)
    logger.info("Tracing on for {s}", s=service)
    return True


def instrument_app(app) -> None:
    """A server span per HTTP request, named after the route template."""
    if not enabled():
        return
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    FastAPIInstrumentor.instrument_app(
        app, tracer_provider=_provider, excluded_urls="health,metrics"
    )


def shutdown() -> None:
    """For tests: back to off."""
    global _tracer, _propagator, _provider, _sqlalchemy
    if _sqlalchemy is not None:
        _sqlalchemy.uninstrument()
    _tracer = _propagator = _provider = _sqlalchemy = None


@contextmanager
def span(name: str, parent: str | None = None, **attributes: Any) -> Iterator[Any]:
    """A span around the block, or nothing when tracing is off.

    `parent` is a W3C traceparent that arrived from another process; without it the span
    joins whatever span is current in this one.
    """
    if _tracer is None:
        yield None
        return
    context = _propagator.extract({"traceparent": parent}) if parent else None
    kept = {k: v for k, v in attributes.items() if v is not None}
    with _tracer.start_as_current_span(name, context=context, attributes=kept) as current:
        yield current


def traceparent() -> str | None:
    """The current span as a W3C traceparent, to hand to another process."""
    if _tracer is None:
        return None
    carrier: dict[str, str] = {}
    _propagator.inject(carrier)
    return carrier.get("traceparent")


@dataclass(frozen=True)
class OpenSpan:
    """A span that is ended by hand, for work that does not fit a `with` block."""

    traceparent: str | None = None
    _span: Any = None

    def end(self, error: BaseException | None = None) -> None:
        if self._span is None:
            return
        if error is not None:
            from opentelemetry.trace import StatusCode

            self._span.record_exception(error)
            self._span.set_status(StatusCode.ERROR)
        self._span.end()


def start(name: str, parent: str | None = None, **attributes: Any) -> OpenSpan:
    """Start a span that never becomes the current one. Without `parent` it starts a trace."""
    if _tracer is None:
        return OpenSpan()
    from opentelemetry import trace
    from opentelemetry.context import Context

    context = _propagator.extract({"traceparent": parent}) if parent else Context()
    kept = {k: v for k, v in attributes.items() if v is not None}
    started = _tracer.start_span(name, context=context, attributes=kept)
    carrier: dict[str, str] = {}
    _propagator.inject(carrier, context=trace.set_span_in_context(started, context))
    return OpenSpan(carrier.get("traceparent"), started)
