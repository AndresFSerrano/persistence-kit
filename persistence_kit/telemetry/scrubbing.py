"""What a log line may say: the scrubbers the formatters run on every record.

``SecretScrubber`` (the default) hides tokens, passwords and secret fields and
keeps only the last four characters of a document. ``PrivateDataScrubber`` does
that and also drops the values that database drivers, validation errors and
quoted text carry, for apps that keep personal data in their tables. An app can
pass its own subclass to ``configure_logging``.
"""

import logging
import re
from typing import Any

from persistence_kit.telemetry.privacy import private_message, private_trace, private_value

MASK = "***"
TOKEN_MARK = "[token]"
DOCUMENT_TAIL = 4
JWT = re.compile(r"eyJ[\w-]+\.[\w-]+\.[\w-]+")
SECRET_PAIR = re.compile(r"(?i)(\"?\b(?:password|clave)\b\"?\s*[:=]\s*\"?)[^\"&\s,}]+")
SECRET_KEYS = frozenset(
    {
        "password",
        "clave",
        "token",
        "access_token",
        "refresh_token",
        "authorization",
        "x-encrypted-key",
    }
)
DOCUMENT_KEYS = frozenset({"document", "documento", "cedula"})


def redact(text: str) -> str:
    """Replace JWTs with ``[token]`` and the value of ``password=``/``clave:`` pairs with ``***``."""
    if "eyJ" in text:
        text = JWT.sub(TOKEN_MARK, text)
    lowered = text.lower()
    if "password" in lowered or "clave" in lowered:
        text = SECRET_PAIR.sub(r"\1***", text)
    return text


class SecretScrubber:
    """Hides secrets and documents in messages, extra fields and tracebacks."""

    def message(self, record: logging.LogRecord) -> str:
        return redact(record.getMessage())

    def value(self, key: str, value: Any) -> Any:
        lowered = key.lower()
        if lowered in SECRET_KEYS:
            return MASK
        if lowered in DOCUMENT_KEYS and value:
            return MASK + str(value)[-DOCUMENT_TAIL:]
        if isinstance(value, str):
            return redact(value)
        if isinstance(value, dict):
            return {inner: self.value(str(inner), item) for inner, item in value.items()}
        return value

    def exception(self, record: logging.LogRecord) -> str:
        if not record.exc_info:
            return ""
        return redact(logging.Formatter().formatException(record.exc_info))


class PrivateDataScrubber(SecretScrubber):
    """``SecretScrubber`` plus the values of database errors, validation input, quoted text and long numbers."""

    def message(self, record: logging.LogRecord) -> str:
        return redact(private_message(record))

    def value(self, key: str, value: Any) -> Any:
        return super().value(key, private_value(value))

    def exception(self, record: logging.LogRecord) -> str:
        return redact(private_trace(record))
