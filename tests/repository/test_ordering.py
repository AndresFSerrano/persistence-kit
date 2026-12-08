from dataclasses import dataclass
from operator import itemgetter

from persistence_kit.repository.ordering import order_rows

ROWS = [
    {"id": 3, "rank": 1},
    {"id": 1, "rank": 2},
    {"id": 2, "rank": 1},
    {"id": 4, "rank": 2},
]


def _ids(rows: list[dict]) -> list:
    return [row["id"] for row in rows]


def test_rows_follow_the_sort_value_and_then_the_primary_key():
    ordered = order_rows(ROWS, primary_key=itemgetter("id"), sort_value=itemgetter("rank"))

    assert _ids(ordered) == [2, 3, 1, 4]


def test_a_descending_order_is_the_ascending_one_reversed():
    ordered = order_rows(ROWS, primary_key=itemgetter("id"), sort_value=itemgetter("rank"), descending=True)

    assert _ids(ordered) == [4, 1, 3, 2]


def test_rows_without_a_sort_value_follow_the_primary_key():
    assert _ids(order_rows(ROWS, primary_key=itemgetter("id"))) == [1, 2, 3, 4]
    assert _ids(order_rows(ROWS, primary_key=itemgetter("id"), descending=True)) == [4, 3, 2, 1]


def test_the_incoming_rows_are_left_untouched():
    rows = list(ROWS)

    order_rows(rows, primary_key=itemgetter("id"), sort_value=itemgetter("rank"))

    assert rows == ROWS


@dataclass(frozen=True)
class UnorderedKey:
    code: str


def test_primary_keys_that_cannot_be_compared_leave_ties_in_their_incoming_order():
    rows = [
        {"id": UnorderedKey("c"), "rank": 2},
        {"id": UnorderedKey("a"), "rank": 1},
        {"id": UnorderedKey("b"), "rank": 1},
    ]

    ordered = order_rows(rows, primary_key=itemgetter("id"), sort_value=itemgetter("rank"))

    assert [row["id"].code for row in ordered] == ["a", "b", "c"]
