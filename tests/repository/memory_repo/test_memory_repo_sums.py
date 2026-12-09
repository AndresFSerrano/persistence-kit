from dataclasses import dataclass
from enum import Enum
from functools import partial
from operator import attrgetter, itemgetter
from typing import Optional
from uuid import UUID

import pytest

from persistence_kit.repository import NonNumericFieldError, QueryError, UnknownFieldError
from persistence_kit.repository.memory_repo.memory_repo import MemoryRepository
from persistence_kit.repository.transaction import transaction


class Channel(str, Enum):
    WEB = "web"
    WHATSAPP = "whatsapp"


@dataclass
class Usage:
    id: int
    rule_id: Optional[UUID]
    model: str
    channel: Channel
    day: str
    messages: int
    tokens: Optional[int]
    cost: float


def _rule(number: int) -> UUID:
    return UUID(f"aaaaaaaa-0000-0000-0000-{number:012d}")


RULE_A, RULE_B, RULE_C = _rule(1), _rule(2), _rule(3)
ROWS = [
    Usage(1, RULE_A, "turbo", Channel.WEB, "2026-11-01", 3, 100, 0.25),
    Usage(2, RULE_A, "turbo", Channel.WHATSAPP, "2026-11-02", 2, None, 0.5),
    Usage(3, RULE_A, "basic", Channel.WEB, "2026-11-02", 1, 40, 0.25),
    Usage(4, RULE_B, "turbo", Channel.WEB, "2026-11-03", 5, 60, 0.75),
    Usage(5, RULE_B, "basic", Channel.WHATSAPP, "2026-11-10", 4, 10, 0.5),
    Usage(6, RULE_C, "large", Channel.WEB, "2026-11-15", 1, None, 0.0),
    Usage(7, None, "turbo", Channel.WHATSAPP, "2026-11-20", 2, 20, 0.25),
    Usage(8, RULE_C, "large", Channel.WEB, "2026-12-01", 9, 90, 1.5),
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


async def _usage_repo() -> MemoryRepository[Usage, int]:
    repo = MemoryRepository[Usage, int](id_getter=attrgetter("id"), entity_type=Usage)
    for row in ROWS:
        await repo.add(row)
    return repo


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


@pytest.mark.asyncio
async def test_sums_grouped_by_one_field_over_a_range_of_dates():
    repo = await _usage_repo()

    rows = await repo.sum_by_fields(NOVEMBER, sums=SUMS, group_by=["rule_id"])

    assert rows == [
        {"rule_id": None, "messages": 2, "tokens": 20, "cost": 0.25, "row_count": 1},
        {"rule_id": RULE_A, "messages": 6, "tokens": 140, "cost": 1.0, "row_count": 3},
        {"rule_id": RULE_B, "messages": 9, "tokens": 70, "cost": 1.25, "row_count": 2},
        {"rule_id": RULE_C, "messages": 1, "tokens": 0, "cost": 0.0, "row_count": 1},
    ]
    assert await repo.count_groups(NOVEMBER, group_by=["rule_id"]) == 4


@pytest.mark.asyncio
async def test_sums_grouped_by_two_fields_keep_their_types():
    repo = await _usage_repo()

    rows = await repo.sum_by_fields(NOVEMBER, sums=SUMS, group_by=["rule_id", "model"], sort_by="cost", sort_desc=True)

    assert rows[0] == {"rule_id": RULE_B, "model": "turbo", "messages": 5, "tokens": 60, "cost": 0.75, "row_count": 1}
    assert rows[1] == {"rule_id": RULE_A, "model": "turbo", "messages": 5, "tokens": 100, "cost": 0.75, "row_count": 2}
    assert _keys(rows) == BY_COST_DESC
    for row in rows:
        assert [type(row[name]) for name in (*SUMS, "row_count")] == [int, int, float, int]
        assert row["rule_id"] is None or type(row["rule_id"]) is UUID


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_pages_over_groups_that_tie_on_a_sum_never_repeat_nor_skip_a_group(sort_desc):
    repo = await _usage_repo()
    fetch_page = partial(
        repo.sum_by_fields,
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
    assert len(set(first_walk)) == await repo.count_groups(NOVEMBER, group_by=["rule_id", "model"]) == 6


@pytest.mark.asyncio
async def test_groups_follow_a_grouped_field_or_the_number_of_rows():
    repo = await _usage_repo()
    by_rule = partial(repo.sum_by_fields, NOVEMBER, sums=["messages"], group_by=["rule_id"])

    ascending = await by_rule(sort_by="rule_id")
    descending = await by_rule(sort_by="rule_id", sort_desc=True)
    by_rows = await by_rule(sort_by="row_count", sort_desc=True)
    by_model = await repo.sum_by_fields(NOVEMBER, sums=["messages"], group_by=["rule_id", "model"], sort_by="model")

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
    repo = await _usage_repo()

    november = await repo.sum_by_fields(NOVEMBER, sums=SUMS)
    everything = await repo.sum_by_fields({}, sums=SUMS)

    assert november == [{"messages": 18, "tokens": 230, "cost": 2.5, "row_count": 7}]
    assert everything == [{"messages": 27, "tokens": 320, "cost": 4.0, "row_count": 8}]
    assert await repo.count_groups(NOVEMBER, group_by=[]) == 1


@pytest.mark.asyncio
async def test_list_filters_and_logical_groups_choose_the_rows():
    repo = await _usage_repo()

    listed = await repo.sum_by_fields({"model": ["turbo", "basic"]}, sums=["messages"], group_by=["model"])
    either = await repo.sum_by_fields(
        {"or": [{"model": "large"}, {"rule_id": RULE_B}]}, sums=["messages"], group_by=["model"]
    )
    both = await repo.sum_by_fields(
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
    repo = await _usage_repo()
    zeros = [{"messages": 0, "tokens": 0, "cost": 0.0, "row_count": 0}]

    for criteria in ({"model": "none"}, {"and": [{"model": {"in": []}}, {"rule_id": RULE_A}]}, {"model": []}):
        assert await repo.sum_by_fields(criteria, sums=SUMS, group_by=["rule_id"]) == []
        assert await repo.count_groups(criteria, group_by=["rule_id"]) == 0
        total = await repo.sum_by_fields(criteria, sums=SUMS)
        assert total == zeros
        assert [type(value) for value in total[0].values()] == [int, int, float, int]


@pytest.mark.asyncio
async def test_an_enum_group_comes_back_as_the_member_the_rows_hold():
    repo = await _usage_repo()

    rows = await repo.sum_by_fields(NOVEMBER, sums=["messages"], group_by=["channel"])

    assert rows == [
        {"channel": Channel.WEB, "messages": 10, "row_count": 4},
        {"channel": Channel.WHATSAPP, "messages": 8, "row_count": 3},
    ]
    assert [type(row["channel"]) for row in rows] == [Channel, Channel]


@pytest.mark.asyncio
async def test_fields_that_cannot_be_used_are_refused():
    repo = await _usage_repo()

    with pytest.raises(UnknownFieldError):
        await repo.sum_by_fields({}, sums=["messages"], group_by=["missing"])
    with pytest.raises(UnknownFieldError):
        await repo.sum_by_fields({}, sums=["missing"])
    with pytest.raises(UnknownFieldError):
        await repo.count_groups({}, group_by=["missing"])
    with pytest.raises(NonNumericFieldError):
        await repo.sum_by_fields({}, sums=["model"])
    with pytest.raises(QueryError):
        await repo.sum_by_fields({}, sums=["messages"], group_by=["model"], sort_by="tokens")
    with pytest.raises(ValueError):
        await repo.sum_by_fields({"day": {"bad": 1}}, sums=["messages"])


@pytest.mark.asyncio
async def test_a_repository_without_an_entity_type_adds_what_its_rows_hold():
    repo = MemoryRepository[dict, int](id_getter=itemgetter("id"))
    await repo.add({"id": 1, "kind": "a", "amount": 2, "price": 1.5})
    await repo.add({"id": 2, "kind": "a", "amount": 3, "price": 0.5})
    await repo.add({"id": 3, "kind": "b", "amount": None, "price": 2.0, "label": "x"})

    rows = await repo.sum_by_fields({}, sums=["amount", "price"], group_by=["kind"])

    assert rows == [
        {"kind": "a", "amount": 5, "price": 2.0, "row_count": 2},
        {"kind": "b", "amount": 0, "price": 2.0, "row_count": 1},
    ]
    assert [type(rows[0][name]) for name in ("amount", "price")] == [int, float]
    with pytest.raises(NonNumericFieldError):
        await repo.sum_by_fields({}, sums=["label"])


@pytest.mark.asyncio
async def test_sums_inside_a_transaction_see_its_writes():
    repo = await _usage_repo()

    async with transaction():
        await repo.add(Usage(9, RULE_A, "turbo", Channel.WEB, "2026-11-05", 10, 5, 1.0))
        inside = await repo.sum_by_fields(NOVEMBER, sums=["messages"])

    assert inside == [{"messages": 28, "row_count": 8}]
