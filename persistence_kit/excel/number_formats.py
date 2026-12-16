import math
import re
from datetime import date, datetime, timedelta
from enum import Enum

from persistence_kit.excel.sheet import CellValue

_LITERALS = re.compile(r'"[^"]*"|\\.|_.|\*.')
_ELAPSED = re.compile(r"\[(?:h+|m+|s+)\]", re.IGNORECASE)
_BRACKETS = re.compile(r"\[[^\]]*\]")
_BUILTIN_DATES = frozenset({14, 15, 16, 17, *range(27, 32), 34, 35, 36, *range(50, 59)})
_BUILTIN_DATETIMES = frozenset({22})
_BUILTIN_TIMES = frozenset({18, 19, 20, 21, 32, 33, 45, 47})

_PLAIN_INTEGER = re.compile(r"[+-]?\d{1,18}")
_EPOCH_1900 = datetime(1899, 12, 30)
_EPOCH_1904 = datetime(1904, 1, 1)
_PHANTOM_LEAP_DAY = 60
_LAST_SERIAL = 2_958_466
_SECONDS_PER_DAY = 86_400


class NumberKind(Enum):
    NUMBER = "number"
    DATE = "date"
    DATETIME = "datetime"
    TIME = "time"


def kind_of_format(format_id: int, code: str | None) -> NumberKind:
    if code is None:
        return _kind_of_builtin(format_id)
    cleaned = _LITERALS.sub("", code).partition(";")[0]
    if _ELAPSED.search(cleaned):
        return NumberKind.NUMBER
    letters = _BRACKETS.sub("", cleaned).lower()
    if "general" in letters or "#" in letters:
        return NumberKind.NUMBER
    has_clock = "h" in letters or "s" in letters
    has_day = "d" in letters or "y" in letters or ("m" in letters and not has_clock)
    if has_day:
        return NumberKind.DATETIME if has_clock else NumberKind.DATE
    return NumberKind.TIME if has_clock else NumberKind.NUMBER


def _kind_of_builtin(format_id: int) -> NumberKind:
    if format_id in _BUILTIN_DATES:
        return NumberKind.DATE
    if format_id in _BUILTIN_DATETIMES:
        return NumberKind.DATETIME
    return NumberKind.TIME if format_id in _BUILTIN_TIMES else NumberKind.NUMBER


def plain_number(text: str) -> CellValue:
    cleaned = text.strip()
    if _PLAIN_INTEGER.fullmatch(cleaned):
        return int(cleaned)
    try:
        number = float(cleaned)
    except ValueError:
        return cleaned or None
    if not math.isfinite(number):
        return cleaned
    return int(number) if number.is_integer() and abs(number) < 1e18 else number


def _moment(serial: float, uses_1904: bool) -> datetime | None:
    if serial < 0 or serial >= _LAST_SERIAL or (not uses_1904 and int(serial) in (0, _PHANTOM_LEAP_DAY)):
        return None
    epoch = _EPOCH_1904 if uses_1904 else _EPOCH_1900
    if not uses_1904 and serial < _PHANTOM_LEAP_DAY:
        epoch += timedelta(days=1)
    try:
        return epoch + timedelta(days=int(serial), seconds=round(serial % 1 * _SECONDS_PER_DAY))
    except OverflowError:
        return None


def _clock_text(serial: float) -> str:
    seconds = round(serial * _SECONDS_PER_DAY) % _SECONDS_PER_DAY
    hours, rest = divmod(seconds, 3600)
    minutes, remainder = divmod(rest, 60)
    return f"{hours:02}:{minutes:02}" + (f":{remainder:02}" if remainder else "")


def number_value(text: str, kind: NumberKind, uses_1904: bool) -> CellValue:
    value = plain_number(text)
    if kind is NumberKind.NUMBER or not isinstance(value, int | float):
        return value
    if kind is NumberKind.TIME:
        return _clock_text(value) if 0 <= value < 1 else value
    moment = _moment(value, uses_1904)
    if moment is None:
        return value
    return moment if kind is NumberKind.DATETIME else moment.date()


def iso_value(text: str) -> CellValue:
    cleaned = text.strip()
    try:
        if len(cleaned) == len("2026-01-01"):
            return date.fromisoformat(cleaned)
        return datetime.fromisoformat(cleaned).replace(tzinfo=None)
    except ValueError:
        return cleaned or None
