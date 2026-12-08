from dataclasses import dataclass
from functools import partial
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from boto3.dynamodb.conditions import Attr

from persistence_kit.repository.dynamodb_repo.dynamodb_mapper import DynamoMapper
from persistence_kit.repository.dynamodb_repo.dynamodb_repo import (
    DynamoRepository,
    _build_filter,
    _serialize_value,
)


@dataclass
class Entity:
    id: str
    name: str
    value: int


class FakeTable:
    def __init__(self):
        self.items: list[dict] = []
        self.item_count = 0

    def put_item(self, Item: dict, **kwargs):
        condition = kwargs.get("ConditionExpression")
        if condition is not None:
            for item in self.items:
                if item.get("id") == Item.get("id"):
                    raise Exception("ConditionalCheckFailedException")
        for i, item in enumerate(self.items):
            if item.get("id") == Item.get("id"):
                self.items[i] = dict(Item)
                self.item_count = len(self.items)
                return
        self.items.append(dict(Item))
        self.item_count = len(self.items)

    def get_item(self, Key: dict) -> dict:
        for item in self.items:
            if all(item.get(k) == v for k, v in Key.items()):
                return {"Item": dict(item)}
        return {}

    def delete_item(self, Key: dict):
        self.items = [
            item for item in self.items
            if not all(item.get(k) == v for k, v in Key.items())
        ]
        self.item_count = len(self.items)

    def scan(self, **kwargs) -> dict:
        items = list(self.items)
        return {"Items": items}


@pytest.fixture
def mapper():
    return DynamoMapper(Entity, "test_table", unique_fields={"by_name": "name"})


@pytest.fixture
def repo(mapper):
    fake_table = FakeTable()
    r = DynamoRepository.__new__(DynamoRepository)
    r._mapper = mapper
    r._table = fake_table
    r._dynamodb = MagicMock()
    return r


@pytest.mark.asyncio
async def test_add_and_get(repo):
    e = Entity(id="1", name="alice", value=10)
    await repo.add(e)
    result = await repo.get("1")
    assert result is not None
    assert result.id == "1"
    assert result.name == "alice"
    assert result.value == 10


@pytest.mark.asyncio
async def test_get_not_found(repo):
    result = await repo.get("nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_update(repo):
    e = Entity(id="1", name="alice", value=10)
    await repo.add(e)
    updated = Entity(id="1", name="alice_updated", value=20)
    await repo.update(updated)
    result = await repo.get("1")
    assert result.name == "alice_updated"
    assert result.value == 20


@pytest.mark.asyncio
async def test_delete(repo):
    e = Entity(id="1", name="alice", value=10)
    await repo.add(e)
    await repo.delete("1")
    result = await repo.get("1")
    assert result is None


@pytest.mark.asyncio
async def test_list(repo):
    await repo.add(Entity(id="1", name="alice", value=10))
    await repo.add(Entity(id="2", name="bob", value=20))
    result = await repo.list(offset=0, limit=10)
    assert len(result) == 2
    ids = {e.id for e in result}
    assert ids == {"1", "2"}


@pytest.mark.asyncio
async def test_list_with_sort(repo):
    await repo.add(Entity(id="1", name="bob", value=20))
    await repo.add(Entity(id="2", name="alice", value=10))
    result = await repo.list(offset=0, limit=10, sort_by="name")
    assert result[0].name == "alice"
    assert result[1].name == "bob"


@pytest.mark.asyncio
async def test_list_with_sort_desc(repo):
    await repo.add(Entity(id="1", name="alice", value=10))
    await repo.add(Entity(id="2", name="bob", value=20))
    result = await repo.list(offset=0, limit=10, sort_by="name", sort_desc=True)
    assert result[0].name == "bob"


@pytest.mark.asyncio
async def test_list_with_offset(repo):
    await repo.add(Entity(id="1", name="alice", value=10))
    await repo.add(Entity(id="2", name="bob", value=20))
    result = await repo.list(offset=1, limit=10, sort_by="name")
    assert len(result) == 1
    assert result[0].name == "bob"


@pytest.mark.asyncio
async def test_list_invalid_sort_raises(repo):
    with pytest.raises(ValueError):
        await repo.list(offset=0, limit=10, sort_by="nonexistent")


@pytest.mark.asyncio
async def test_count(repo):
    await repo.add(Entity(id="1", name="alice", value=10))
    await repo.add(Entity(id="2", name="bob", value=20))
    assert await repo.count() == 2


@pytest.mark.asyncio
async def test_distinct_values(repo):
    await repo.add(Entity(id="1", name="alice", value=10))
    await repo.add(Entity(id="2", name="bob", value=20))
    await repo.add(Entity(id="3", name="alice", value=30))
    result = await repo.distinct_values("name")
    assert set(result) == {"alice", "bob"}


@pytest.mark.asyncio
async def test_distinct_values_invalid_field_raises(repo):
    with pytest.raises(ValueError):
        await repo.distinct_values("nonexistent")


def test_build_filter_empty_criteria(mapper):
    result = _build_filter(mapper, {})
    assert result is None


def test_build_filter_empty_list_returns_false(mapper):
    result = _build_filter(mapper, {"id": []})
    assert result is False


def test_build_filter_empty_in_range_returns_false(mapper):
    result = _build_filter(mapper, {"id": {"in": []}})
    assert result is False


def test_build_filter_and_group_that_matches_nothing_returns_false(mapper):
    result = _build_filter(mapper, {"and": [{"id": {"in": []}}, {"name": "alice"}]})
    assert result is False


def test_build_filter_or_group_that_matches_nothing_keeps_the_other_branch(mapper):
    result = _build_filter(mapper, {"or": [{"id": {"in": []}}, {"name": "alice"}]})
    assert result == Attr("name").eq("alice")


def test_serialize_value_preserves_strings():
    assert _serialize_value("hello") == "hello"


def test_serialize_value_preserves_ints():
    assert _serialize_value(42) == 42


class PaginatedFakeTable:
    def __init__(self, pages: list[list[dict]]):
        self.pages = pages
        self.scan_calls = 0

    def scan(self, **kwargs) -> dict:
        self.scan_calls += 1
        start_key = kwargs.get("ExclusiveStartKey")
        index = start_key["page"] if start_key is not None else 0
        response: dict[str, Any] = {"Items": list(self.pages[index])}
        if index + 1 < len(self.pages):
            response["LastEvaluatedKey"] = {"page": index + 1}
        return response


def _paginated_repo(mapper, pages: list[list[dict]]):
    table = PaginatedFakeTable(pages)
    repo = DynamoRepository.__new__(DynamoRepository)
    repo._mapper = mapper
    repo._table = table
    repo._dynamodb = MagicMock()
    return repo, table


PAGES = [
    [{"id": "1", "name": "first", "value": 1}],
    [{"id": "2", "name": "second", "value": 2}],
    [{"id": "3", "name": "third", "value": 3}],
]


@pytest.mark.asyncio
async def test_list_by_fields_stops_scanning_once_the_limit_is_covered(mapper):
    repo, table = _paginated_repo(mapper, PAGES)

    results = await repo.list_by_fields({"name": "first"}, offset=0, limit=1)

    assert table.scan_calls == 1
    assert len(results) == 1


@pytest.mark.asyncio
async def test_list_by_fields_scans_every_page_when_sorting(mapper):
    repo, table = _paginated_repo(mapper, PAGES)

    await repo.list_by_fields({"name": "first"}, offset=0, limit=1, sort_by="name")

    assert table.scan_calls == len(PAGES)


@pytest.mark.asyncio
async def test_count_by_fields_scans_every_page(mapper):
    repo, table = _paginated_repo(mapper, PAGES)

    total = await repo.count_by_fields({"name": "first"})

    assert table.scan_calls == len(PAGES)
    assert total == len(PAGES)


class UnstableScanTable:
    """Returns its items in a different order on every scan, as DynamoDB promises no scan order."""

    def __init__(self, items: list[dict]):
        self._items = items
        self._scans = 0

    def scan(self, **kwargs) -> dict:
        self._scans += 1
        turn = self._scans % len(self._items)
        return {"Items": self._items[turn:] + self._items[:turn]}


TIED_ITEMS = [
    {"id": "2", "name": "queued", "value": 1},
    {"id": "5", "name": "queued", "value": 1},
    {"id": "4", "name": "queued", "value": 2},
    {"id": "1", "name": "queued", "value": 1},
    {"id": "3", "name": "queued", "value": 2},
]
TIED_IDS_BY_VALUE = ["1", "2", "5", "3", "4"]


def _unstable_repo(mapper):
    repo = DynamoRepository.__new__(DynamoRepository)
    repo._mapper = mapper
    repo._table = UnstableScanTable(TIED_ITEMS)
    repo._dynamodb = MagicMock()
    return repo


async def _walk_pages(fetch_page, page_size: int = 2) -> list[str]:
    ids: list[str] = []
    offset = 0
    while True:
        page = await fetch_page(offset=offset, limit=page_size)
        ids.extend(entity.id for entity in page)
        if len(page) < page_size:
            return ids
        offset += page_size


async def _assert_one_order_across_pages(fetch_page, expected: list[str]) -> None:
    first_walk = await _walk_pages(fetch_page)
    second_walk = await _walk_pages(fetch_page)

    assert first_walk == expected
    assert second_walk == first_walk
    assert sorted(first_walk) == ["1", "2", "3", "4", "5"]


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_list_pages_over_tied_rows_follow_the_sort_and_then_the_id(mapper, sort_desc):
    repo = _unstable_repo(mapper)

    await _assert_one_order_across_pages(
        partial(repo.list, sort_by="value", sort_desc=sort_desc),
        TIED_IDS_BY_VALUE[::-1] if sort_desc else TIED_IDS_BY_VALUE,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_list_by_fields_pages_over_tied_rows_follow_the_sort_and_then_the_id(mapper, sort_desc):
    repo = _unstable_repo(mapper)

    await _assert_one_order_across_pages(
        partial(repo.list_by_fields, {"name": "queued"}, sort_by="value", sort_desc=sort_desc),
        TIED_IDS_BY_VALUE[::-1] if sort_desc else TIED_IDS_BY_VALUE,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_unsorted_list_pages_follow_the_id(mapper, sort_desc):
    repo = _unstable_repo(mapper)

    await _assert_one_order_across_pages(
        partial(repo.list, sort_desc=sort_desc),
        ["5", "4", "3", "2", "1"] if sort_desc else ["1", "2", "3", "4", "5"],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_unsorted_list_by_fields_without_a_limit_follows_the_id(mapper, sort_desc):
    repo = _unstable_repo(mapper)

    first = await repo.list_by_fields({"name": "queued"}, offset=1, limit=None, sort_desc=sort_desc)
    second = await repo.list_by_fields({"name": "queued"}, offset=1, limit=None, sort_desc=sort_desc)

    assert [entity.id for entity in first] == (["4", "3", "2", "1"] if sort_desc else ["2", "3", "4", "5"])
    assert second == first


@pytest.mark.asyncio
async def test_unsorted_list_by_fields_with_a_limit_keeps_the_scan_order(mapper):
    repo, table = _paginated_repo(mapper, [[TIED_ITEMS[1], TIED_ITEMS[0]], [TIED_ITEMS[3]]])

    results = await repo.list_by_fields({"name": "queued"}, offset=0, limit=2)

    assert table.scan_calls == 1
    assert [entity.id for entity in results] == ["5", "2"]
