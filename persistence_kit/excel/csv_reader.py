import csv
from collections import Counter
from collections.abc import Iterator
from io import StringIO
from itertools import islice

from persistence_kit.excel.errors import TableReadError, TableTooLargeError
from persistence_kit.excel.limits import (
    DEFAULT_MAX_COLUMNS,
    check_column,
    check_row,
    check_text,
    rectangular,
    validate_limits,
)
from persistence_kit.utils.text import decode_text

_DELIMITERS = (";", "\t", ",")
_DELIMITER_HINT = "sep="
_SAMPLE_ROWS = 50


def _without_hint(text: str) -> tuple[str, str | None]:
    first_line, _, rest = text.partition("\n")
    hint = first_line.rstrip("\r")
    if hint[: len(_DELIMITER_HINT)].lower() != _DELIMITER_HINT:
        return text, None
    delimiter = hint[len(_DELIMITER_HINT) :]
    return (rest, delimiter) if delimiter in _DELIMITERS else (text, None)


def _records(text: str, delimiter: str) -> Iterator[list[str]]:
    try:
        yield from csv.reader(StringIO(text, newline=""), delimiter=delimiter)
    except csv.Error as exc:
        if "field limit" in str(exc):
            raise TableTooLargeError("A cell has too many characters") from exc
        raise TableReadError(f"The text is not a valid CSV: {exc}") from exc


def _fit(text: str, delimiter: str) -> tuple[float, int]:
    try:
        widths = [len(record) for record in islice(_records(text, delimiter), _SAMPLE_ROWS) if record]
    except TableReadError:
        return 0.0, 0
    if not widths:
        return 0.0, 0
    width, repetitions = Counter(widths).most_common(1)[0]
    return (repetitions / len(widths), width) if width > 1 else (0.0, 0)


def _delimiter_of(text: str) -> str:
    fits = {delimiter: _fit(text, delimiter) for delimiter in _DELIMITERS}
    best = max(_DELIMITERS, key=fits.__getitem__)
    if fits[best][1]:
        return best
    present = Counter({delimiter: text.count(delimiter) for delimiter in _DELIMITERS})
    return present.most_common(1)[0][0]


def _filled(record: list[str]) -> list[str]:
    last = max((position for position, value in enumerate(record, start=1) if value), default=0)
    return record[:last]


def read_csv(
    data: bytes, *, max_rows: int, max_columns: int = DEFAULT_MAX_COLUMNS
) -> list[list[str]]:
    validate_limits(max_rows, max_columns)
    decoded = decode_text(data)
    if decoded is None:
        raise TableReadError("The content is not text")
    text, hinted = _without_hint(decoded)
    rows: list[list[str]] = []
    for number, record in enumerate(_records(text, hinted or _delimiter_of(text)), start=1):
        values = _filled(record)
        if not values:
            continue
        check_row(number, max_rows)
        check_column(len(values), max_columns)
        for value in values:
            check_text(len(value))
        rows.extend([] for _ in range(number - len(rows) - 1))
        rows.append(values)
    return rectangular(rows, "")
