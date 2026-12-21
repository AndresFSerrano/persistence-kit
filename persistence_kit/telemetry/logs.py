"""Log lines with the request context, in JSON for Loki or in text for a terminal."""

import json
import logging
import sys
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any, TextIO

from persistence_kit.telemetry.context import current_context, set_actor_key
from persistence_kit.telemetry.scrubbing import SecretScrubber

HANDLER_NAME = "persistence_kit.observability"
SECURITY_LOGGER = "security"
SECURITY_EVENT = "security_event"
TEXT_FORMAT = "text"
SERVER_LOGGERS = ("uvicorn", "uvicorn.error")
ACCESS_LOGGER = "uvicorn.access"
CONTEXT_FIELDS = ("transaction_id", "session_id", "client_ip", "username", "document", "business_id", "actor")
OPTIONAL_CONTEXT_FIELDS = CONTEXT_FIELDS[1:]
RECORD_FIELDS = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime", "taskName", "color_message"}


CONTEXT_MARK = "_request_context_fields"


def context_values() -> dict[str, Any]:
    context = current_context()
    return {name: getattr(context, name) if context else None for name in CONTEXT_FIELDS}


class RequestContextFilter(logging.Filter):
    """Adds the request context to a record when the handler writes it.

    A field the call already set, through ``extra`` or on the record, is left
    alone: the context only fills what is missing, so ``extra`` never collides
    with it and its value is the one written.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if hasattr(record, CONTEXT_MARK):
            return True
        filled = []
        for name, value in context_values().items():
            if name not in vars(record):
                setattr(record, name, value)
                filled.append(name)
        setattr(record, CONTEXT_MARK, frozenset(filled))
        return True


def context_of(record: logging.LogRecord) -> dict[str, Any]:
    """The context fields the filter filled in, or the current context when the record skipped the filter."""
    filled = getattr(record, CONTEXT_MARK, None)
    if filled is not None:
        return {name: getattr(record, name, None) for name in CONTEXT_FIELDS if name in filled}
    own = vars(record)
    return {name: value for name, value in context_values().items() if name not in own}


def environment_of(settings: Any) -> str:
    environment = getattr(settings, "environment", None)
    if environment:
        return str(environment)
    stage = getattr(settings, "stage", None)
    return str(getattr(stage, "value", stage) or "")


class LogFields:
    """Splits a record into its context fields and its scrubbed extra fields."""

    def __init__(self, scrubber: SecretScrubber | None = None) -> None:
        self.scrubber = scrubber or SecretScrubber()

    def of(self, record: logging.LogRecord) -> dict[str, Any]:
        context = context_of(record)
        fields: dict[str, Any] = {"transaction_id": context.get("transaction_id")}
        for name in OPTIONAL_CONTEXT_FIELDS:
            value = context.get(name)
            if value is not None:
                fields[name] = value
        for key, value in vars(record).items():
            if key not in RECORD_FIELDS and key not in context and not key.startswith("_"):
                fields[key] = self.scrubber.value(key, value)
        exception = self.scrubber.exception(record)
        if exception:
            fields["exception"] = exception
        return fields


class JsonLogFormatter(logging.Formatter):
    """One JSON object per line: ``timestamp, level, logger, event, service, version, environment``, the context and the extras."""

    def __init__(
        self,
        *,
        service: str = "",
        version: str = "",
        environment: str = "",
        scrubber: SecretScrubber | None = None,
    ) -> None:
        super().__init__()
        self._fields = LogFields(scrubber)
        self._identity = {"service": service, "version": version, "environment": environment}

    def format(self, record: logging.LogRecord) -> str:
        line: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "event": self._fields.scrubber.message(record),
            **self._identity,
        }
        line.update(self._fields.of(record))
        return json.dumps(line, default=str, ensure_ascii=False)


class TextLogFormatter(logging.Formatter):
    """``HH:MM:SS LEVEL logger event key=value ...``, for reading in a terminal."""

    def __init__(self, *, scrubber: SecretScrubber | None = None) -> None:
        super().__init__()
        self._fields = LogFields(scrubber)

    def format(self, record: logging.LogRecord) -> str:
        moment = datetime.fromtimestamp(record.created).strftime("%H:%M:%S")
        extras = " ".join(f"{key}={value}" for key, value in self._fields.of(record).items() if value is not None)
        message = self._fields.scrubber.message(record)
        return f"{moment} {record.levelname} {record.name} {message} {extras}".rstrip()


def build_formatter(settings: Any, scrubber: SecretScrubber | None = None) -> logging.Formatter:
    if str(getattr(settings, "log_format", "json")).lower() == TEXT_FORMAT:
        return TextLogFormatter(scrubber=scrubber)
    return JsonLogFormatter(
        service=getattr(settings, "service_name", ""),
        version=getattr(settings, "service_version", ""),
        environment=environment_of(settings),
        scrubber=scrubber,
    )


def configure_logging(
    settings: Any,
    *,
    scrubber: SecretScrubber | None = None,
    filters: Iterable[logging.Filter] = (),
    stream: TextIO | None = None,
) -> logging.Handler:
    """Write every log record to ``stream`` (stdout by default) with the request context.

    ``LOG_FORMAT`` picks ``json`` (default) or ``text``. ``scrubber`` decides what
    a line may say (``SecretScrubber`` by default, ``PrivateDataScrubber`` for
    apps with personal data). ``filters`` are extra ``logging.Filter`` objects
    of the app, run on the handler before each line is written, after the
    request context is on the record. Calling it again
    replaces the handler instead of adding a second one. The uvicorn loggers go
    through this handler; its access log is off, since ``RequestContextMiddleware``
    writes one line per request.
    """
    set_actor_key(getattr(settings, "log_actor_key", "") or "")
    everyone = logging.getLogger()
    for handler in [found for found in everyone.handlers if found.get_name() == HANDLER_NAME]:
        everyone.removeHandler(handler)
    handler = logging.StreamHandler(stream or sys.stdout)
    handler.set_name(HANDLER_NAME)
    handler.setFormatter(build_formatter(settings, scrubber))
    handler.addFilter(RequestContextFilter())
    for extra in filters:
        handler.addFilter(extra)
    everyone.addHandler(handler)
    everyone.setLevel(str(getattr(settings, "log_level", "INFO")).upper())
    for name in SERVER_LOGGERS:
        server = logging.getLogger(name)
        server.handlers.clear()
        server.propagate = True
    logging.getLogger(ACCESS_LOGGER).disabled = True
    return handler


def record_security_event(event: str, **fields: Any) -> None:
    """Write a ``security_event`` line on the ``security`` logger, at WARNING.

    Events in use: ``login_failed``, ``login_locked``, ``two_factor_failed``,
    ``forbidden``, ``rate_limited``, ``audit_refused``, ``body_decrypt_failed``.
    ``fields`` are extra fields of the line, scrubbed like any other.
    """
    logging.getLogger(SECURITY_LOGGER).warning(SECURITY_EVENT, extra={**fields, SECURITY_EVENT: event})
