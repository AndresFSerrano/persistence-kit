from collections.abc import Sequence
from typing import TypeVar

from persistence_kit.excel.errors import TableTooLargeError

Value = TypeVar("Value")

DEFAULT_MAX_COLUMNS = 60
MAX_CELL_CHARACTERS = 32_767


def validate_limits(max_rows: int, max_columns: int) -> None:
    if max_rows < 1 or max_columns < 1:
        raise ValueError("max_rows and max_columns must be at least 1")


def check_row(number: int, max_rows: int) -> None:
    if number > max_rows:
        raise TableTooLargeError(f"The table has more than {max_rows} rows")


def check_column(number: int, max_columns: int) -> None:
    if number > max_columns:
        raise TableTooLargeError(f"The table has more than {max_columns} columns")


def check_text(length: int) -> None:
    if length > MAX_CELL_CHARACTERS:
        raise TableTooLargeError(f"A cell has more than {MAX_CELL_CHARACTERS} characters")


def rectangular(rows: Sequence[Sequence[Value]], blank: Value) -> list[list[Value]]:
    width = max((len(row) for row in rows), default=0)
    return [[*row, *[blank] * (width - len(row))] for row in rows]
