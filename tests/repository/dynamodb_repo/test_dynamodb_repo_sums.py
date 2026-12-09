import operator
from dataclasses import dataclass
from enum import Enum
from functools import partial
from typing import Any, Optional
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from persistence_kit.repository import NonNumericFieldError, QueryError, UnknownFieldError
from persistence_kit.repository.dynamodb_repo.dynamodb_mapper import DynamoMapper
from persistence_kit.repository.dynamodb_repo.dynamodb_repo import DynamoRepository


class Channel(str, Enum):
    WEB = "web"
    WHATSAPP = "whatsapp"


@dataclass
class Usage:
    id: "UUID"
    model: str
    channel: Channel
    day: str
    messages: int
    cost: float
    rule_id: "Optional[UUID]" = None
    tokens: Optional[int] = None


def _numbered(prefix: str, number: int) -> UUID:
    return UUID(f"{prefix * 8}-0000-0000-0000-{number:012d}")


RULE_A, RULE_B, RULE_C = _numbered("a", 1), _numbered("a", 2), _numbered("a", 3)


def _usage(number: int, rule: Optional[UUID], model: str, channel: Channel, day: str, *counters: Any) -> Usage:
    messages, tokens, cost = counters
    return Usage(_numbered("b", number), model, channel, day, messages, cost, rule, tokens)


ROWS = [
    _usage(1, RULE_A, "turbo", Channel.WEB, "2026-11-01", 3, 100, 0.25),
    _usage(2, RULE_A, "turbo", Channel.WHATSAPP, "2026-11-02", 2, None, 0.5),
    _usage(3, RULE_A, "basic", Channel.WEB, "2026-11-02", 1, 40, 0.25),
    _usage(4, RULE_B, "turbo", Channel.WEB, "2026-11-03", 5, 60, 0.75),
    _usage(5, RULE_B, "basic", Channel.WHATSAPP, "2026-11-10", 4, 10, 0.5),
    _usage(6, RULE_C, "large", Channel.WEB, "2026-11-15", 1, None, 0.0),
    _usage(7, None, "turbo", Channel.WHATSAPP, "2026-11-20", 2, 20, 0.25),
    _usage(8, RULE_C, "large", Channel.WEB, "2026-12-01", 9, 90, 1.5),
]
NOVEMBER = {"day": {"gte": "2026-11-01", "lte": "2026-11-30"}}
SUMS = ["messages", "tokens", "cost"]
BY_COST_DESC = [
    (RULE_B, "turbo"),
    (RULE_A, "turbo"),
    (RULE_B, "basic"),
    (RULE_A, "basic"),
    (None, "turbo"),
    (RULE_C, "large"),
]
COMPARISONS = {
    "=": operator.eq,
    "<>": operator.ne,
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
}


def _holds(condition: Any, item: dict) -> bool:
    expression = condition.get_expression()
    name, values = expression["operator"], expression["values"]
    if name == "AND":
        return all(_holds(value, item) for value in values)
    if name == "OR":
        return any(_holds(value, item) for value in values)
    current = item.get(values[0].name)
    if name == "IN":
        return current in values[1]
    return current is not None and COMPARISONS[name](current, values[1])


class FilteringTable:
    def __init__(self, page_size: Optional[int] = None):
        self.items: list[dict] = []
        self.scan_calls = 0
        self._page_size = page_size
        self._scans = 0

    def put_item(self, Item: dict, **kwargs) -> None:
        self.items.append(dict(Item))

    def scan(self, **kwargs) -> dict:
        self.scan_calls += 1
        start = kwargs.get("ExclusiveStartKey", {"position": 0})["position"]
        if start == 0:
            self._scans += 1
        turn = self._scans % len(self.items)
        turned = self.items[turn:] + self.items[:turn]
        end = len(turned) if self._page_size is None else start + self._page_size
        condition = kwargs.get("FilterExpression")
        page = [item for item in turned[start:end] if condition is None or _holds(condition, item)]
        response: dict[str, Any] = {"Items": page}
        if end < len(turned):
            response["LastEvaluatedKey"] = {"position": end}
        return response


async def _usage_repo(page_size: Optional[int] = None) -> tuple[DynamoRepository, FilteringTable]:
    table = FilteringTable(page_size)
    repo = DynamoRepository.__new__(DynamoRepository)
    repo._mapper = DynamoMapper(Usage, "usage")
    repo._table = table
    repo._dynamodb = MagicMock()
    for row in ROWS:
        await repo.add(row)
    return repo, table


def _keys(rows) -> list[tuple]:
    return [(row["rule_id"], row["model"]) for row in rows]


async def _walk_pages(fetch_page, page_size: int = 2) -> list[tuple]:
    keys: list[tuple] = []
    offset = 0
    while True:
        page = await fetch_page(offset=offset, limit=page_size)
        keys.extend(_keys(page))
        if len(page) < page_size:
            return keys
        offset += page_size


def test_the_dynamodb_repository_implements_the_sums_of_the_contract():
    assert not DynamoRepository.__abstractmethods__


@pytest.mark.asyncio
async def test_sums_grouped_by_one_field_over_a_range_of_dates():
    usage, _ = await _usage_repo()

    rows = await usage.sum_by_fields(NOVEMBER, sums=SUMS, group_by=["rule_id"])

    assert rows == [
        {"rule_id": None, "messages": 2, "tokens": 20, "cost": 0.25, "row_count": 1},
        {"rule_id": RULE_A, "messages": 6, "tokens": 140, "cost": 1.0, "row_count": 3},
        {"rule_id": RULE_B, "messages": 9, "tokens": 70, "cost": 1.25, "row_count": 2},
        {"rule_id": RULE_C, "messages": 1, "tokens": 0, "cost": 0.0, "row_count": 1},
    ]
    assert await usage.count_groups(NOVEMBER, group_by=["rule_id"]) == 4


@pytest.mark.asyncio
async def test_sums_grouped_by_two_fields_keep_their_types():
    usage, _ = await _usage_repo()

    rows = await usage.sum_by_fields(NOVEMBER, sums=SUMS, group_by=["rule_id", "model"], sort_by="cost", sort_desc=True)

    assert rows[0] == {"rule_id": RULE_B, "model": "turbo", "messages": 5, "tokens": 60, "cost": 0.75, "row_count": 1}
    assert rows[1] == {"rule_id": RULE_A, "model": "turbo", "messages": 5, "tokens": 100, "cost": 0.75, "row_count": 2}
    assert _keys(rows) == BY_COST_DESC
    for row in rows:
        assert [type(row[name]) for name in (*SUMS, "row_count")] == [int, int, float, int]
        assert row["rule_id"] is None or type(row["rule_id"]) is UUID


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_pages_over_groups_that_tie_on_a_sum_never_repeat_nor_skip_a_group(sort_desc):
    usage, _ = await _usage_repo()
    fetch_page = partial(
        usage.sum_by_fields,
        NOVEMBER,
        sums=["cost"],
        group_by=["rule_id", "model"],
        sort_by="cost",
        sort_desc=sort_desc,
    )

    first_walk = await _walk_pages(fetch_page)
    second_walk = await _walk_pages(fetch_page)

    assert first_walk == (BY_COST_DESC if sort_desc else BY_COST_DESC[::-1])
    assert second_walk == first_walk
    assert len(set(first_walk)) == await usage.count_groups(NOVEMBER, group_by=["rule_id", "model"]) == 6


@pytest.mark.asyncio
async def test_groups_follow_a_grouped_field_or_the_number_of_rows():
    usage, _ = await _usage_repo()
    by_rule = partial(usage.sum_by_fields, NOVEMBER, sums=["messages"], group_by=["rule_id"])

    ascending = await by_rule(sort_by="rule_id")
    descending = await by_rule(sort_by="rule_id", sort_desc=True)
    by_rows = await by_rule(sort_by="row_count", sort_desc=True)
    by_model = await usage.sum_by_fields(NOVEMBER, sums=["messages"], group_by=["rule_id", "model"], sort_by="model")

    assert [row["rule_id"] for row in ascending] == [None, RULE_A, RULE_B, RULE_C]
    assert [row["rule_id"] for row in descending] == [RULE_C, RULE_B, RULE_A, None]
    assert [row["rule_id"] for row in by_rows] == [RULE_A, RULE_B, RULE_C, None]
    assert _keys(by_model) == [
        (RULE_A, "basic"),
        (RULE_B, "basic"),
        (RULE_C, "large"),
        (None, "turbo"),
        (RULE_A, "turbo"),
        (RULE_B, "turbo"),
    ]


@pytest.mark.asyncio
async def test_without_groups_there_is_one_total_row():
    usage, _ = await _usage_repo()

    november = await usage.sum_by_fields(NOVEMBER, sums=SUMS)
    everything = await usage.sum_by_fields({}, sums=SUMS)

    assert november == [{"messages": 18, "tokens": 230, "cost": 2.5, "row_count": 7}]
    assert everything == [{"messages": 27, "tokens": 320, "cost": 4.0, "row_count": 8}]
    assert await usage.sum_by_fields(NOVEMBER, sums=SUMS, offset=1) == []
    assert await usage.sum_by_fields(NOVEMBER, sums=SUMS, limit=0) == []
    assert await usage.count_groups(NOVEMBER, group_by=[]) == 1


@pytest.mark.asyncio
async def test_list_filters_and_logical_groups_choose_the_rows():
    usage, _ = await _usage_repo()

    listed = await usage.sum_by_fields({"model": ["turbo", "basic"]}, sums=["messages"], group_by=["model"])
    either = await usage.sum_by_fields(
        {"or": [{"model": "large"}, {"rule_id": RULE_B}]}, sums=["messages"], group_by=["model"]
    )
    both = await usage.sum_by_fields(
        {"and": [NOVEMBER, {"or": [{"model": "large"}, {"rule_id": RULE_B}]}]}, sums=["messages"]
    )

    assert listed == [
        {"model": "basic", "messages": 5, "row_count": 2},
        {"model": "turbo", "messages": 12, "row_count": 4},
    ]
    assert either == [
        {"model": "basic", "messages": 4, "row_count": 1},
        {"model": "large", "messages": 10, "row_count": 2},
        {"model": "turbo", "messages": 5, "row_count": 1},
    ]
    assert both == [{"messages": 10, "row_count": 3}]


@pytest.mark.asyncio
async def test_nothing_matching_gives_no_groups_and_a_total_row_of_zeros():
    usage, table = await _usage_repo()
    zeros = [{"messages": 0, "tokens": 0, "cost": 0.0, "row_count": 0}]

    for criteria in ({"model": "none"}, {"and": [{"model": {"in": []}}, {"rule_id": RULE_A}]}, {"model": []}):
        assert await usage.sum_by_fields(criteria, sums=SUMS, group_by=["rule_id"]) == []
        assert await usage.count_groups(criteria, group_by=["rule_id"]) == 0
        total = await usage.sum_by_fields(criteria, sums=SUMS)
        assert total == zeros
        assert [type(value) for value in total[0].values()] == [int, int, float, int]
    assert table.scan_calls == 3


@pytest.mark.asyncio
async def test_an_enum_group_comes_back_as_its_stored_value():
    usage, _ = await _usage_repo()

    rows = await usage.sum_by_fields(NOVEMBER, sums=["messages"], group_by=["channel"])

    assert rows == [
        {"channel": "web", "messages": 10, "row_count": 4},
        {"channel": "whatsapp", "messages": 8, "row_count": 3},
    ]
    assert [type(row["channel"]) for row in rows] == [str, str]


@pytest.mark.asyncio
async def test_fields_that_cannot_be_used_are_refused():
    usage, _ = await _usage_repo()

    with pytest.raises(UnknownFieldError):
        await usage.sum_by_fields({}, sums=["messages"], group_by=["missing"])
    with pytest.raises(UnknownFieldError):
        await usage.sum_by_fields({}, sums=["missing"])
    with pytest.raises(UnknownFieldError):
        await usage.count_groups({}, group_by=["missing"])
    with pytest.raises(NonNumericFieldError):
        await usage.sum_by_fields({}, sums=["model"])
    with pytest.raises(QueryError):
        await usage.sum_by_fields({}, sums=["messages"], group_by=["model"], sort_by="tokens")
    with pytest.raises(ValueError):
        await usage.sum_by_fields({"day": {"bad": 1}}, sums=["messages"])


@pytest.mark.asyncio
async def test_sums_scan_every_page_of_the_table():
    usage, table = await _usage_repo(page_size=3)

    filtered = await usage.sum_by_fields(NOVEMBER, sums=["messages"])
    everything = await usage.sum_by_fields({}, sums=["messages"])
    groups = await usage.count_groups({}, group_by=["model"])

    assert filtered == [{"messages": 18, "row_count": 7}]
    assert everything == [{"messages": 27, "row_count": 8}]
    assert groups == 3
    assert table.scan_calls == 9
