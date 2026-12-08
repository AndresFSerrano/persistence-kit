from __future__ import annotations

from typing import Any, Callable, Iterable, TypeVar

T = TypeVar("T")


def _by_primary_key(rows: list[T], primary_key: Callable[[T], Any], descending: bool) -> list[T]:
    try:
        return sorted(rows, key=primary_key, reverse=descending)
    except TypeError:
        return rows


def order_rows(
    rows: Iterable[T],
    *,
    primary_key: Callable[[T], Any],
    sort_value: Callable[[T], Any] | None = None,
    descending: bool = False,
) -> list[T]:
    """Total order for a listing: the sort value first, the primary key last, both in one direction.

    Primary keys that cannot be compared leave tied rows in their incoming order.
    """
    ordered = _by_primary_key(list(rows), primary_key, descending)
    if sort_value is not None:
        ordered.sort(key=sort_value, reverse=descending)
    return ordered
