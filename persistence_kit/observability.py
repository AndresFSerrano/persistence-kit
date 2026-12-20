"""Logs, traces and request context shared by the apps of the kit.

Everything is loaded on first use: importing this module loads neither
FastAPI nor OpenTelemetry. Tracing needs ``persistence-kit[observability]``.
"""

from importlib import import_module

_EXPORTS = {
    "configure_observability": "persistence_kit.telemetry.setup",
    "wrap_with_request_context": "persistence_kit.telemetry.setup",
    "configure_logging": "persistence_kit.telemetry.logs",
    "record_security_event": "persistence_kit.telemetry.logs",
    "JsonLogFormatter": "persistence_kit.telemetry.logs",
    "TextLogFormatter": "persistence_kit.telemetry.logs",
    "configure_tracing": "persistence_kit.telemetry.tracing",
    "transaction_id_generator": "persistence_kit.telemetry.tracing",
    "trace_engine": "persistence_kit.telemetry.tracing",
    "RequestContextMiddleware": "persistence_kit.telemetry.middleware",
    "RequestContext": "persistence_kit.telemetry.context",
    "REQUEST_ID_HEADER": "persistence_kit.telemetry.context",
    "bind_user": "persistence_kit.telemetry.context",
    "bind_session": "persistence_kit.telemetry.context",
    "bind_log_context": "persistence_kit.telemetry.context",
    "actor_fingerprint": "persistence_kit.telemetry.context",
    "current_transaction_id": "persistence_kit.telemetry.context",
    "client_ip": "persistence_kit.telemetry.context",
    "client_city": "persistence_kit.telemetry.context",
    "client_country": "persistence_kit.telemetry.context",
    "client_ip_from": "persistence_kit.telemetry.context",
    "transaction_id_from": "persistence_kit.telemetry.context",
    "viewer_city_from": "persistence_kit.telemetry.context",
    "viewer_country_from": "persistence_kit.telemetry.context",
    "redact": "persistence_kit.telemetry.scrubbing",
    "SecretScrubber": "persistence_kit.telemetry.scrubbing",
    "PrivateDataScrubber": "persistence_kit.telemetry.scrubbing",
    "described": "persistence_kit.telemetry.privacy",
    "PrivateErrorFilter": "persistence_kit.telemetry.privacy",
    "PrivateAddressFilter": "persistence_kit.telemetry.privacy",
}

__all__ = list(_EXPORTS)


def __getattr__(name: str):
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(_EXPORTS[name]), name)
    globals()[name] = value
    return value
