"""Prometheus metrics, JSON logs carrying the trace id, and span helpers for the event services."""

from __future__ import annotations

import json
import logging
import sys
import time
from contextlib import contextmanager

from opentelemetry import trace
from opentelemetry.trace import SpanKind
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

_KINDS = {"producer": SpanKind.PRODUCER, "consumer": SpanKind.CONSUMER, "server": SpanKind.SERVER}
_LAT = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)


@contextmanager
def span(name: str, ctx=None, attributes: dict | None = None, kind: str = ""):
    tracer = trace.get_tracer("roc.events")
    with tracer.start_as_current_span(
        name, context=ctx, kind=_KINDS.get(kind, SpanKind.INTERNAL), attributes=attributes
    ) as s:
        yield s


class JsonFormatter(logging.Formatter):
    """One JSON object per line. Extra fields are passed as `extra={"ctx": {...}}`."""

    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        sc = trace.get_current_span().get_span_context()
        out = {
            "ts": round(record.created, 6),
            "level": record.levelname,
            "service": self.service,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if sc.is_valid:
            out["trace_id"] = format(sc.trace_id, "032x")
            out["span_id"] = format(sc.span_id, "016x")
        out.update(getattr(record, "ctx", {}))
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


def setup_logging(service: str, level: str) -> None:
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(JsonFormatter(service))
    logging.basicConfig(level=level, handlers=[h], force=True)
    logging.getLogger("uvicorn.access").disabled = True


class ServiceMetrics:
    def __init__(self, service: str):
        r = self.registry = CollectorRegistry()
        self.service = service
        self.http = Counter("roc_events_http_requests_total", "HTTP requests", ["route", "status"], registry=r)
        self.http_latency = Histogram(
            "roc_events_http_request_seconds", "HTTP latency", ["route"], registry=r, buckets=_LAT
        )
        self.consumed = Counter(
            "roc_events_consumed_total",
            "Events handled: applied, duplicate, held, late, ignored, retried or dead_lettered",
            ["consumer", "result"],
            registry=r,
        )
        self.lag = Gauge(
            "roc_events_consumer_lag", "Events in the stream not yet acknowledged", ["consumer"], registry=r
        )
        self.ack_pending = Gauge(
            "roc_events_consumer_ack_pending", "Delivered, not yet acknowledged", ["consumer"], registry=r
        )
        self.age = Histogram(
            "roc_events_event_age_seconds",
            "Producer timestamp to commit in this service",
            ["consumer"],
            registry=r,
            buckets=_LAT,
        )
        self.batch_seconds = Histogram(
            "roc_events_batch_seconds", "Time to handle one fetched batch", ["consumer"], registry=r, buckets=_LAT
        )
        self.published = Counter("roc_events_published_total", "Events confirmed by the broker", registry=r)
        self.outbox_pending = Gauge("roc_events_outbox_pending", "Committed events not yet published", registry=r)
        self.outbox_oldest = Gauge("roc_events_outbox_oldest_seconds", "Age of the oldest unpublished row", registry=r)
        self.held = Gauge("roc_events_holdback_events", "Events held until a gap is filled", ["scope"], registry=r)
        self.blocked = Gauge(
            "roc_events_holdback_blocked_keys", "Keys waiting on a missing event for too long", ["scope"], registry=r
        )
        self.released = Counter(
            "roc_events_released_total", "Held events handled once the gap was filled", ["scope", "result"], registry=r
        )
        self.skipped = Counter(
            "roc_events_gap_skips_total", "Sequence gaps given up on", ["scope", "actor"], registry=r
        )
        self.rejected = Counter(
            "roc_events_rejected_total", "Requests refused by back-pressure", ["reason"], registry=r
        )
        self.inflight = Gauge("roc_events_inflight", "Events waiting for a broker acknowledgement", registry=r)
        self.loop_up = Gauge(
            "roc_events_loop_up", "1 while a background loop makes progress, 0 when it is dead", ["loop"], registry=r
        )
        self.loop_crashes = Counter(
            "roc_events_loop_crashes_total", "Unexpected ends of a background loop", ["loop"], registry=r
        )
        self.started = Gauge("roc_events_start_time_seconds", "Service start time", registry=r)
        self.started.set(time.time())

    def render(self) -> bytes:
        return generate_latest(self.registry)
