"""Hides personal data before a log line leaves the process.

Error messages from the database drivers carry the values of the row
(``DETAIL: Key (phone)=(...)``), validation errors carry the input, and free
text may quote what a person typed. These helpers keep the type of the error,
the names of tables, columns and fields, and drop the values.
"""

import logging
import re
import traceback
from collections.abc import Iterator
from functools import cache
from typing import Any

from pydantic import ValidationError

HIDDEN = "<oculto>"
STATEMENT_LENGTH = 500
CAUSE = "\nThe above exception was the direct cause of the following exception:\n"
CONTEXT = "\nDuring handling of the above exception, another exception occurred:\n"
DATABASE_MODULES = ("sqlalchemy", "asyncpg", "psycopg")
DATABASE_NAMES = ("table_name", "column_name", "constraint_name", "sqlstate")
STATES_ABOUT_THE_SCHEMA = ("08", "25", "26", "28", "3D", "3F", "40", "42", "53", "54", "55", "57", "58")
ERRORS_WITHOUT_DATA = (AttributeError, ImportError, NameError, OSError, TypeError)
QUOTED = re.compile(r"['\"].*['\"]", re.DOTALL)
LONG_NUMBER = re.compile(r"\d{6,}")
DATABASE_TEXT = re.compile(
    r"\((?:sqlalchemy|asyncpg|psycopg|sqlite3|builtins)\.|<class '|\[SQL: |\[parameters: |DETAIL: |input_value=.*",
    re.DOTALL,
)


@cache
def errors_with_fields() -> tuple[type[BaseException], ...]:
    try:
        from fastapi.exceptions import RequestValidationError, ResponseValidationError
    except ImportError:
        return (ValidationError,)
    return (ValidationError, RequestValidationError, ResponseValidationError)


def _fields(error: Any) -> str:
    return ", ".join(f"{'.'.join(str(part) for part in found['loc'])} ({found['type']})" for found in error.errors())


def _driver_error(error: BaseException) -> BaseException:
    original = getattr(error, "orig", None) or error
    return original.__cause__ or original


def _database_text(error: BaseException) -> str:
    driver = _driver_error(error)
    parts = [f"{name}={getattr(driver, name)}" for name in DATABASE_NAMES if getattr(driver, name, None)]
    if driver is not error:
        parts.insert(0, type(driver).__name__)
    if str(getattr(driver, "sqlstate", "") or "").startswith(STATES_ABOUT_THE_SCHEMA):
        parts.append(str(driver).partition("\n")[0])
    elif not type(driver).__module__.startswith(DATABASE_MODULES):
        parts.append(_message(driver))
    statement = getattr(error, "statement", None)
    if statement:
        parts.append(f"sql={' '.join(statement.split())[:STATEMENT_LENGTH]}")
    return " ".join(part for part in parts if part)


def _without_quotes(text: str) -> str:
    found, quoted = DATABASE_TEXT.search(text), QUOTED.search(text)
    if found is None:
        return QUOTED.sub(HIDDEN, text)
    start = min(found.start(), quoted.start()) if quoted else found.start()
    return f"{text[:start]}{HIDDEN}"


def _message(error: BaseException) -> str:
    if type(error).__module__.startswith(DATABASE_MODULES):
        return _database_text(error)
    if isinstance(error, errors_with_fields()):
        return _fields(error)
    if isinstance(error, ERRORS_WITHOUT_DATA) or type(error).__module__ == "sqlite3":
        return str(error)
    return LONG_NUMBER.sub(HIDDEN, _without_quotes(str(error)))


def described(error: BaseException) -> str:
    """The error type and a message without the values it carried."""
    message = _message(error)
    return f"{type(error).__name__}: {message}" if message else type(error).__name__


def _trace(error: BaseException, seen: set[int]) -> Iterator[str]:
    seen.add(id(error))
    before = error.__cause__ or (None if error.__suppress_context__ else error.__context__)
    if before is not None and id(before) not in seen:
        yield from _trace(before, seen)
        yield CAUSE if error.__cause__ is not None else CONTEXT
    yield "Traceback (most recent call last):"
    yield from (frame.rstrip("\n") for frame in traceback.format_tb(error.__traceback__))
    yield described(error)
    for nested in getattr(error, "exceptions", ()):
        if id(nested) not in seen:
            yield CAUSE
            yield from _trace(nested, seen)


def private_trace(record: logging.LogRecord) -> str:
    """The traceback of the record with every exception line passed through ``described``."""
    error = record.exc_info[1] if isinstance(record.exc_info, tuple) else None
    return "\n".join(_trace(error, set())) if error is not None else ""


def private_value(value: Any) -> Any:
    if isinstance(value, BaseException):
        return described(value)
    if isinstance(value, str):
        found = DATABASE_TEXT.search(value)
        return f"{value[: found.start()]}{HIDDEN}" if found else value
    return value


def _private_arguments(arguments: Any) -> Any:
    if isinstance(arguments, dict):
        return {key: private_value(value) for key, value in arguments.items()}
    return tuple(private_value(value) for value in arguments) if isinstance(arguments, tuple) else arguments


def private_message(record: logging.LogRecord) -> str:
    """The rendered message of the record without database values or exception payloads."""
    said, arguments = str(private_value(record.msg)), _private_arguments(record.args)
    return private_value(said % arguments if arguments else said)


class PrivateErrorFilter(logging.Filter):
    """Rewrites message, arguments and traceback of a record so other handlers get them clean too."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg, record.args = private_value(record.msg), _private_arguments(record.args)
        record.exc_text = private_trace(record) or record.exc_text
        return True


class PrivateAddressFilter(logging.Filter):
    """Drops the query string of the paths in access log lines."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.args, tuple):
            record.args = tuple(_without_query(value) for value in record.args)
        return True


def _without_query(value: Any) -> Any:
    if isinstance(value, str) and value.startswith("/"):
        return value.partition("?")[0]
    return value


PRIVATE_ERROR = PrivateErrorFilter()
PRIVATE_ADDRESS = PrivateAddressFilter()
