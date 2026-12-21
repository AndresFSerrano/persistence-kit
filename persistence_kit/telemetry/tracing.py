"""OpenTelemetry tracing: one global tracer provider, OTLP/HTTP export and the instrumentations.

The trace id of a request is its transaction id, so a log line and its trace
are found with the same value. This module imports only the standard library
at the top, because the SQLAlchemy engine factory of the kit calls
``trace_engine`` on every engine it builds, with or without the
``observability`` extra installed.
"""

import importlib
import weakref
from typing import Any

from persistence_kit.telemetry.context import current_context, current_transaction_id

REQUEST_ID_HEADER = "X-Request-ID"
HTTP_CLIENTS = (("httpx2", "HTTPX2ClientInstrumentor"), ("httpx", "HTTPXClientInstrumentor"))


class TracingState:
    """What tracing has already set up in this process."""

    provider: Any = None
    http_clients: list[Any] = []
    engines: "weakref.WeakSet[Any]" = weakref.WeakSet()
    traced_engines: "weakref.WeakSet[Any]" = weakref.WeakSet()


def tracing_active() -> bool:
    return TracingState.provider is not None


def transaction_id_generator() -> Any:
    """A ``RandomIdGenerator`` whose trace id is the transaction id of the current request."""
    from opentelemetry.sdk.trace.id_generator import RandomIdGenerator

    class TransactionIdGenerator(RandomIdGenerator):
        def generate_trace_id(self) -> int:
            context = current_context()
            if context is None:
                return super().generate_trace_id()
            return int(context.transaction_id, 16)

    return TransactionIdGenerator()


def _instrument_engine(engine: Any) -> None:
    if engine in TracingState.traced_engines:
        return
    from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor

    SQLAlchemyInstrumentor().instrument(
        engine=getattr(engine, "sync_engine", engine),
        tracer_provider=TracingState.provider,
    )
    TracingState.traced_engines.add(engine)


def trace_engine(engine: Any) -> Any:
    """Trace the statements of an engine, now if tracing is on or as soon as it starts."""
    TracingState.engines.add(engine)
    if tracing_active():
        _instrument_engine(engine)
    return engine


def add_request_id(span: Any, request: Any) -> None:
    """Request hook of the httpx instrumentations: ``X-Request-ID`` is the transaction id, unless the caller set one."""
    transaction_id = current_transaction_id()
    headers = getattr(request, "headers", None)
    if transaction_id and headers is not None and REQUEST_ID_HEADER not in headers:
        headers[REQUEST_ID_HEADER] = transaction_id


async def add_request_id_async(span: Any, request: Any) -> None:
    add_request_id(span, request)


def _loaded(module_name: str) -> Any:
    try:
        return importlib.import_module(module_name)
    except ImportError:
        return None


def _instrument_http_clients() -> None:
    """Trace ``httpx`` and ``httpx2``, each one only if it is installed and the instrumentation knows it.

    httpx2 goes first: after ``httpx2.alias_httpx()`` both names are the httpx2 module,
    which is traced once, by the instrumentor that knows it.
    """
    from opentelemetry.instrumentation import httpx as instrumentation

    for module_name, instrumentor_name in HTTP_CLIENTS:
        module = _loaded(module_name)
        instrumentor = getattr(instrumentation, instrumentor_name, None)
        if module is None or instrumentor is None or any(module is done for done in TracingState.http_clients):
            continue
        instrumentor().instrument(
            tracer_provider=TracingState.provider,
            request_hook=add_request_id,
            async_request_hook=add_request_id_async,
        )
        TracingState.http_clients.append(module)


def _otlp_processor(endpoint: str) -> Any:
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    return BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint))


def _build_provider(settings: Any, processor: Any, environment: str) -> Any:
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased

    resource = Resource.create(
        {
            "service.name": getattr(settings, "service_name", "api"),
            "service.version": getattr(settings, "service_version", ""),
            "deployment.environment": environment,
        }
    )
    ratio = float(getattr(settings, "traces_sample_ratio", 1.0))
    provider = TracerProvider(
        resource=resource,
        sampler=ParentBased(TraceIdRatioBased(ratio)),
        id_generator=transaction_id_generator(),
    )
    provider.add_span_processor(processor)
    return provider


def configure_tracing(
    app: Any,
    settings: Any,
    *,
    environment: str = "",
    span_processor: Any = None,
    excluded_paths: tuple[str, ...] = (),
) -> bool:
    """Start tracing for the process and instrument FastAPI, httpx, httpx2 and SQLAlchemy.

    Off when ``OTLP_TRACES_ENDPOINT`` is empty and no ``span_processor`` is
    given. The tracer provider is created once per process and set as the
    global one; a second app reuses it.
    """
    endpoint = getattr(settings, "otlp_traces_endpoint", "") or ""
    if span_processor is None and not endpoint:
        return False
    from opentelemetry import trace
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    if TracingState.provider is None:
        TracingState.provider = _build_provider(settings, span_processor or _otlp_processor(endpoint), environment)
        trace.set_tracer_provider(TracingState.provider)
    _instrument_http_clients()
    for engine in list(TracingState.engines):
        _instrument_engine(engine)
    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=TracingState.provider,
        excluded_urls=",".join(f"{path}$" for path in excluded_paths) or None,
    )
    return True
