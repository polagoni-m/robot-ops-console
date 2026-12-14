"""OpenTelemetry setup.

Spans are exported to a JSON-lines file per process (one span per line) so that a
command can be followed UI -> API -> gRPC -> bridge -> ack without running a collector.
If ROC_OTLP_ENDPOINT is set and the OTLP exporter package is installed, spans are
also sent over OTLP/HTTP.
"""

from __future__ import annotations

import json
import os
import threading
from collections.abc import Sequence
from pathlib import Path

from opentelemetry import trace
from opentelemetry.propagate import extract, inject
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult

_configured = False
_file_exporter: JsonlSpanExporter | None = None


class JsonlSpanExporter(SpanExporter):
    def __init__(self, path: str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        lines = []
        for s in spans:
            ctx = s.get_span_context()
            parent = s.parent
            lines.append(
                json.dumps(
                    {
                        "trace_id": format(ctx.trace_id, "032x"),
                        "span_id": format(ctx.span_id, "016x"),
                        "parent_span_id": format(parent.span_id, "016x") if parent else None,
                        "name": s.name,
                        "service": s.resource.attributes.get("service.name"),
                        "start_ns": s.start_time,
                        "end_ns": s.end_time,
                        "attributes": dict(s.attributes or {}),
                    }
                )
            )
        with self._lock, self.path.open("a") as f:
            f.write("\n".join(lines) + "\n")
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:  # pragma: no cover - nothing to release
        pass


def setup_tracing(service_name: str, trace_file: str | None) -> trace.Tracer:
    global _configured, _file_exporter
    if _configured:
        # one provider per process; a later call (e.g. a new app in tests) only redirects the file
        if trace_file and _file_exporter:
            _file_exporter.path = Path(trace_file)
            _file_exporter.path.parent.mkdir(parents=True, exist_ok=True)
    else:
        provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
        if trace_file:
            _file_exporter = JsonlSpanExporter(trace_file)
            provider.add_span_processor(BatchSpanProcessor(_file_exporter, schedule_delay_millis=500))
        endpoint = os.environ.get("ROC_OTLP_ENDPOINT")
        if endpoint:
            try:
                from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

                provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
            except ImportError:  # pragma: no cover
                pass
        trace.set_tracer_provider(provider)
        _configured = True
    return trace.get_tracer(service_name)


def shutdown_tracing() -> None:
    """Flush pending spans (the provider itself lives for the whole process)."""
    provider = trace.get_tracer_provider()
    if hasattr(provider, "force_flush"):
        provider.force_flush()


def inject_dict() -> dict[str, str]:
    carrier: dict[str, str] = {}
    inject(carrier)
    return carrier


def extract_ctx(carrier: dict[str, str]):
    return extract(carrier)
