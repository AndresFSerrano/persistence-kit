from dataclasses import dataclass, replace
from decimal import Decimal
from enum import Enum
from typing import Any, Optional, Union
from uuid import UUID

import pytest

from persistence_kit.contracts.repository import Repository
from persistence_kit.repository import (
    MemoryRepository,
    MongoRepository,
    NonNumericFieldError,
    QueryError,
    SqlAlchemyRepository,
    UnknownFieldError,
)
from persistence_kit.repository.grouped_sums import (
    ROW_COUNT,
    aggregate_rows,
    build_row,
    count_row_groups,
    empty_result,
    group_fields,
    order_fields,
    plan_grouped_sums,
)
from persistence_kit.repository_factory.view.populating_repository import PopulatingRepository


class Channel(Enum):
    WEB = "web"
    PHONE = "phone"


@dataclass
class Usage:
    id: UUID
    rule: Optional[str]
    model: str
    channel: Channel
    tags: list[str]
    day: str
    messages: int
    tokens: "int | None"
    cost: Union[float, None]
    active: bool
    row_count: int = 0


def _read(row: dict, name: str) -> Any:
    return row.get(name)


def _row(rule: Optional[str], model: str, messages: int, cost: float, tokens: Optional[int] = None) -> dict:
    return {"rule": rule, "model": model, "messages": messages, "cost": cost, "tokens": tokens}


ROWS = [
    _row("a", "turbo", 3, 0.25, 100),
    _row("a", "turbo", 2, 0.5),
    _row("a", "basic", 1, 0.25, 40),
    _row("b", "turbo", 5, 0.75, 60),
    _row("b", "basic", 4, 0.5, 10),
    _row("c", "large", 1, 0.0),
    _row(None, "turbo", 2, 0.25, 20),
]


def _keys(rows: list[dict]) -> list[tuple]:
    return [(row["rule"], row["model"]) for row in rows]


@pytest.mark.parametrize(
    "implementation",
    [MemoryRepository, MongoRepository, SqlAlchemyRepository, PopulatingRepository],
)
def test_every_repository_implements_the_sums_of_the_contract(implementation):
    assert {"sum_by_fields", "count_groups"} <= Repository.__abstractmethods__
    assert not implementation.__abstractmethods__


def test_a_plan_keeps_the_fields_and_the_type_of_each_sum():
    plan = plan_grouped_sums(
        Usage,
        sums=["messages", "tokens", "cost"],
        group_by=["rule", "model"],
        sort_by="cost",
        sort_desc=True,
        offset=4,
        limit=2,
    )

    assert plan.entity == "Usage"
    assert plan.group_by == ("rule", "model")
    assert plan.sums == ("messages", "tokens", "cost")
    assert plan.sum_types == (int, int, float)
    assert (plan.sort_by, plan.sort_desc, plan.offset, plan.limit) == ("cost", True, 4, 2)


def test_the_order_puts_the_sort_field_first_and_the_grouped_fields_after_it():
    by_sum = plan_grouped_sums(Usage, sums=["cost"], group_by=["rule", "model"], sort_by="cost")
    by_group = plan_grouped_sums(Usage, sums=["cost"], group_by=["rule", "model"], sort_by="model")
    unsorted = plan_grouped_sums(Usage, sums=["cost"], group_by=["rule", "model"])

    assert order_fields(by_sum) == ("cost", "rule", "model")
    assert order_fields(by_group) == ("model", "rule")
    assert order_fields(unsorted) == ("rule", "model")


@pytest.mark.parametrize("option", ["group_by", "sums", "sort_by"])
def test_a_field_the_entity_does_not_have_is_refused(option):
    options = {"sums": ["messages"], option: "missing" if option == "sort_by" else ["missing"]}

    with pytest.raises(UnknownFieldError) as raised:
        plan_grouped_sums(Usage, **options)

    assert raised.value.field == "missing"
    assert "Usage" in str(raised.value)


@pytest.mark.parametrize("name", ["model", "day", "id", "active", "channel", "tags"])
def test_a_sum_of_a_field_that_is_not_a_number_is_refused(name):
    with pytest.raises(NonNumericFieldError) as raised:
        plan_grouped_sums(Usage, sums=[name])

    assert raised.value.field == name


def test_the_errors_of_a_query_are_value_errors_of_one_family():
    assert issubclass(UnknownFieldError, QueryError)
    assert issubclass(NonNumericFieldError, QueryError)
    assert issubclass(QueryError, ValueError)


@pytest.mark.parametrize(
    "options, message",
    [
        ({"sums": []}, "at least one field"),
        ({"sums": "messages"}, "sums expects a list"),
        ({"sums": ["messages"], "group_by": "rule"}, "group_by expects a list"),
        ({"sums": ["messages", "messages"]}, "more than once"),
        ({"sums": ["messages"], "group_by": ["rule", "rule"]}, "more than once"),
        ({"sums": ["messages"], "group_by": ["messages"]}, "grouped and summed"),
        ({"sums": ["messages"], "group_by": ["tags"]}, "cannot be grouped"),
        ({"sums": [ROW_COUNT]}, "number of rows"),
        ({"sums": ["messages"], "group_by": [ROW_COUNT]}, "number of rows"),
        ({"sums": ["messages"], "sort_by": "model"}, "sort_by takes"),
        ({"sums": ["messages"], "offset": -1}, "offset"),
        ({"sums": ["messages"], "limit": -1}, "limit"),
    ],
)
def test_a_query_that_cannot_be_run_as_asked_is_refused(options, message):
    with pytest.raises(QueryError, match=message):
        plan_grouped_sums(Usage, **options)


def test_grouped_fields_are_checked_on_their_own():
    assert group_fields(Usage, ["rule", "model"]) == ("rule", "model")
    assert group_fields(Usage, []) == ()
    with pytest.raises(UnknownFieldError):
        group_fields(Usage, ["missing"])
    with pytest.raises(QueryError):
        group_fields(Usage, ["tags"])


def test_without_an_entity_type_the_fields_are_taken_as_given():
    plan = plan_grouped_sums(None, sums=["anything"], group_by=["whatever"])

    assert plan.sum_types == (None,)
    assert plan.entity == "the entity"


def test_rows_are_added_up_per_group_and_follow_the_grouped_fields():
    plan = plan_grouped_sums(Usage, sums=["messages", "tokens", "cost"], group_by=["rule"])

    assert aggregate_rows(ROWS, plan, _read) == [
        {"rule": None, "messages": 2, "tokens": 20, "cost": 0.25, ROW_COUNT: 1},
        {"rule": "a", "messages": 6, "tokens": 140, "cost": 1.0, ROW_COUNT: 3},
        {"rule": "b", "messages": 9, "tokens": 70, "cost": 1.25, ROW_COUNT: 2},
        {"rule": "c", "messages": 1, "tokens": 0, "cost": 0.0, ROW_COUNT: 1},
    ]


def test_groups_that_tie_on_a_sum_follow_the_grouped_fields_in_the_same_direction():
    descending = plan_grouped_sums(
        Usage, sums=["cost"], group_by=["rule", "model"], sort_by="cost", sort_desc=True, limit=None
    )
    ascending = plan_grouped_sums(Usage, sums=["cost"], group_by=["rule", "model"], sort_by="cost", limit=None)

    expected = [("b", "turbo"), ("a", "turbo"), ("b", "basic"), ("a", "basic"), (None, "turbo"), ("c", "large")]
    assert _keys(aggregate_rows(ROWS, descending, _read)) == expected
    assert _keys(aggregate_rows(ROWS, ascending, _read)) == expected[::-1]


def test_groups_can_follow_the_number_of_rows():
    plan = plan_grouped_sums(Usage, sums=["messages"], group_by=["rule"], sort_by=ROW_COUNT, sort_desc=True)

    assert [row["rule"] for row in aggregate_rows(ROWS, plan, _read)] == ["a", "b", "c", None]


def test_offset_and_limit_cut_the_groups_after_ordering():
    plan = plan_grouped_sums(Usage, sums=["messages"], group_by=["rule"], offset=1, limit=2)
    beyond = plan_grouped_sums(Usage, sums=["messages"], group_by=["rule"], offset=4)
    nothing = plan_grouped_sums(Usage, sums=["messages"], group_by=["rule"], limit=0)

    assert [row["rule"] for row in aggregate_rows(ROWS, plan, _read)] == ["a", "b"]
    assert aggregate_rows(ROWS, beyond, _read) == []
    assert aggregate_rows(ROWS, nothing, _read) == []


def test_without_groups_there_is_one_total_row_also_when_nothing_matches():
    plan = plan_grouped_sums(Usage, sums=["messages", "tokens", "cost"])
    zero = {"messages": 0, "tokens": 0, "cost": 0.0, ROW_COUNT: 0}

    assert aggregate_rows(ROWS, plan, _read) == [{"messages": 18, "tokens": 230, "cost": 2.5, ROW_COUNT: 7}]
    assert aggregate_rows([], plan, _read) == [zero]
    assert empty_result(plan) == [zero]
    assert [type(value) for value in empty_result(plan)[0].values()] == [int, int, float, int]


def test_with_groups_nothing_matching_means_no_rows():
    plan = plan_grouped_sums(Usage, sums=["messages"], group_by=["rule"])

    assert aggregate_rows([], plan, _read) == []
    assert empty_result(plan) == []


def test_the_total_row_is_paged_like_any_other_group():
    skipped = plan_grouped_sums(Usage, sums=["messages"], offset=1)
    cut = plan_grouped_sums(Usage, sums=["messages"], limit=0)

    assert aggregate_rows(ROWS, skipped, _read) == []
    assert empty_result(skipped) == []
    assert empty_result(cut) == []


@pytest.mark.parametrize(
    "value, sum_type, expected",
    [
        (None, int, 0),
        (None, float, 0.0),
        (None, None, 0),
        (7, int, 7),
        (7, float, 7.0),
        (Decimal("7"), int, 7),
        (Decimal("7.5"), float, 7.5),
        (7.0, int, 7),
        (7.5, int, 7.5),
        (7.0, None, 7.0),
        (7, None, 7),
    ],
)
def test_a_sum_takes_the_type_of_its_field(value, sum_type, expected):
    plan = replace(plan_grouped_sums(None, sums=["amount"]), sum_types=(sum_type,))

    row = build_row(plan, (), [value], 3)

    assert row == {"amount": expected, ROW_COUNT: 3}
    assert type(row["amount"]) is type(expected)


def test_a_value_that_is_not_a_number_cannot_be_added():
    plan = plan_grouped_sums(None, sums=["messages"])

    with pytest.raises(NonNumericFieldError):
        aggregate_rows([{"messages": "3"}], plan, _read)
    with pytest.raises(NonNumericFieldError):
        aggregate_rows([{"messages": True}], plan, _read)


def test_enum_groups_are_ordered_by_their_value():
    plan = plan_grouped_sums(Usage, sums=["messages"], group_by=["channel"])
    rows = [
        {"channel": Channel.WEB, "messages": 1},
        {"channel": Channel.PHONE, "messages": 2},
        {"channel": Channel.WEB, "messages": 4},
    ]

    result = aggregate_rows(rows, plan, _read)

    assert result == [
        {"channel": Channel.PHONE, "messages": 2, ROW_COUNT: 1},
        {"channel": Channel.WEB, "messages": 5, ROW_COUNT: 2},
    ]


def test_groups_are_counted_without_adding_anything():
    assert count_row_groups(ROWS, ("rule",), _read) == 4
    assert count_row_groups(ROWS, ("rule", "model"), _read) == 6
    assert count_row_groups(ROWS, (), _read) == 1
    assert count_row_groups([], (), _read) == 1
    assert count_row_groups([], ("rule",), _read) == 0


@dataclass(frozen=True)
class UnorderedKey:
    code: str


def test_group_values_that_cannot_be_compared_leave_ties_in_their_incoming_order():
    plan = plan_grouped_sums(None, sums=["messages"], group_by=["key"], sort_by="messages")
    rows = [
        {"key": UnorderedKey("c"), "messages": 2},
        {"key": UnorderedKey("a"), "messages": 1},
        {"key": UnorderedKey("b"), "messages": 1},
    ]

    result = aggregate_rows(rows, plan, _read)

    assert [row["key"].code for row in result] == ["a", "b", "c"]
