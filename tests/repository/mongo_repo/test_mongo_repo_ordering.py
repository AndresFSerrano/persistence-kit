import os
import uuid
from contextlib import closing
from dataclasses import dataclass
from functools import partial
from operator import itemgetter
from typing import Any, Mapping, Optional

import pytest
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import MongoClient

from persistence_kit.repository.mongo_repo.mongo_mapper import DataclassMapper
from persistence_kit.repository.mongo_repo.mongo_repo import MongoRepository

MONGO_DSN = os.environ.get("PERSISTENCE_KIT_TEST_MONGO_DSN", "")

needs_real_mongo = pytest.mark.skipif(
    not MONGO_DSN,
    reason="Set PERSISTENCE_KIT_TEST_MONGO_DSN to walk pages against a real Mongo",
)


@dataclass
class Ticket:
    id: int
    queue: str
    priority: int


TIED_TICKETS = [
    Ticket(id=2, queue="support", priority=1),
    Ticket(id=5, queue="support", priority=1),
    Ticket(id=4, queue="support", priority=2),
    Ticket(id=1, queue="support", priority=1),
    Ticket(id=3, queue="support", priority=2),
]
TIED_IDS_BY_PRIORITY = [1, 2, 5, 3, 4]


class UnstableCursor:
    """Sorts by the keys it was given and leaves every other tie in the order of that read."""

    def __init__(self, docs: list[dict]):
        self._docs = docs
        self._skip = 0
        self._limit = 0
        self.sort_keys: list[tuple[str, Optional[int]]] = []

    def sort(self, key_or_list: Any, direction: Optional[int] = None) -> "UnstableCursor":
        self.sort_keys = [(key_or_list, direction)] if isinstance(key_or_list, str) else list(key_or_list)
        return self

    def skip(self, count: int) -> "UnstableCursor":
        self._skip = count
        return self

    def limit(self, count: int) -> "UnstableCursor":
        self._limit = count
        return self

    async def to_list(self, length: Optional[int]) -> list[dict]:
        docs = list(self._docs)
        for field, direction in reversed(self.sort_keys):
            docs.sort(key=itemgetter(field), reverse=direction == -1)
        docs = docs[self._skip :]
        return docs[: self._limit] if self._limit else docs


class UnstableCollection:
    """Hands out its documents in a different order on every read, as a find without a sort may."""

    def __init__(self, docs: list[dict]):
        self._docs = docs
        self._reads = 0
        self.cursors: list[UnstableCursor] = []

    def find(self, query: Mapping[str, Any]) -> UnstableCursor:
        self._reads += 1
        turn = self._reads % len(self._docs)
        turned = self._docs[turn:] + self._docs[:turn]
        cursor = UnstableCursor([doc for doc in turned if query.items() <= doc.items()])
        self.cursors.append(cursor)
        return cursor


class FakeDb:
    def __init__(self, collection: UnstableCollection):
        self._collection = collection

    def __getitem__(self, name: str) -> UnstableCollection:
        return self._collection


def _unstable_repo() -> tuple[MongoRepository, UnstableCollection]:
    collection = UnstableCollection(
        [{"_id": ticket.id, "queue": ticket.queue, "priority": ticket.priority} for ticket in TIED_TICKETS]
    )
    return MongoRepository[Ticket, int](FakeDb(collection), DataclassMapper(Ticket, "tickets")), collection


async def _walk_pages(fetch_page, page_size: int = 2) -> list[int]:
    ids: list[int] = []
    offset = 0
    while True:
        page = await fetch_page(offset=offset, limit=page_size)
        ids.extend(ticket.id for ticket in page)
        if len(page) < page_size:
            return ids
        offset += page_size


async def _assert_one_order_across_pages(fetch_page, expected: list[int]) -> None:
    first_walk = await _walk_pages(fetch_page)
    second_walk = await _walk_pages(fetch_page)

    assert first_walk == expected
    assert second_walk == first_walk
    assert sorted(first_walk) == [1, 2, 3, 4, 5]


def _by_priority(sort_desc: bool) -> list[int]:
    return TIED_IDS_BY_PRIORITY[::-1] if sort_desc else TIED_IDS_BY_PRIORITY


def _by_id(sort_desc: bool) -> list[int]:
    return [5, 4, 3, 2, 1] if sort_desc else [1, 2, 3, 4, 5]


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_list_pages_over_tied_rows_follow_the_sort_and_then_the_id(sort_desc):
    repo, _ = _unstable_repo()

    await _assert_one_order_across_pages(
        partial(repo.list, sort_by="priority", sort_desc=sort_desc),
        _by_priority(sort_desc),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_list_by_fields_pages_over_tied_rows_follow_the_sort_and_then_the_id(sort_desc):
    repo, _ = _unstable_repo()

    await _assert_one_order_across_pages(
        partial(repo.list_by_fields, {"queue": "support"}, sort_by="priority", sort_desc=sort_desc),
        _by_priority(sort_desc),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_unsorted_pages_follow_the_id(sort_desc):
    repo, _ = _unstable_repo()

    await _assert_one_order_across_pages(partial(repo.list, sort_desc=sort_desc), _by_id(sort_desc))
    await _assert_one_order_across_pages(
        partial(repo.list_by_fields, {"queue": "support"}, sort_desc=sort_desc),
        _by_id(sort_desc),
    )


SORT_KEY_CASES = [
    ("priority", False, [("priority", 1), ("_id", 1)]),
    ("priority", True, [("priority", -1), ("_id", -1)]),
    ("id", True, [("_id", -1)]),
    (None, False, [("_id", 1)]),
    (None, True, [("_id", -1)]),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_by, sort_desc, expected", SORT_KEY_CASES)
async def test_mongo_is_asked_to_sort_by_the_field_and_then_the_id(sort_by, sort_desc, expected):
    repo, collection = _unstable_repo()

    await repo.list(offset=0, limit=2, sort_by=sort_by, sort_desc=sort_desc)
    await repo.list_by_fields({"queue": "support"}, offset=2, limit=None, sort_by=sort_by, sort_desc=sort_desc)

    assert [cursor.sort_keys for cursor in collection.cursors] == [expected, expected]


@pytest.mark.asyncio
async def test_an_unsorted_list_by_fields_without_offset_or_limit_asks_for_no_sort():
    repo, collection = _unstable_repo()

    await repo.list_by_fields({"queue": "support"}, limit=None)

    assert collection.cursors[0].sort_keys == []


@pytest.fixture
def database_name():
    name = f"pk_order_test_{uuid.uuid4().hex[:12]}"
    yield name
    with closing(MongoClient(MONGO_DSN)) as client:
        client.drop_database(name)


async def _add_tied_tickets(client: AsyncIOMotorClient, database_name: str) -> MongoRepository:
    repo = MongoRepository[Ticket, int](client[database_name], DataclassMapper(Ticket, "tickets"))
    for ticket in TIED_TICKETS:
        await repo.add(ticket)
    return repo


@needs_real_mongo
@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_real_mongo_pages_over_tied_rows_follow_the_sort_and_then_the_id(database_name, sort_desc):
    with closing(AsyncIOMotorClient(MONGO_DSN, uuidRepresentation="standard")) as client:
        repo = await _add_tied_tickets(client, database_name)

        await _assert_one_order_across_pages(
            partial(repo.list, sort_by="priority", sort_desc=sort_desc),
            _by_priority(sort_desc),
        )
        await _assert_one_order_across_pages(
            partial(repo.list_by_fields, {"queue": "support"}, sort_by="priority", sort_desc=sort_desc),
            _by_priority(sort_desc),
        )


@needs_real_mongo
@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_real_mongo_unsorted_pages_follow_the_id(database_name, sort_desc):
    with closing(AsyncIOMotorClient(MONGO_DSN, uuidRepresentation="standard")) as client:
        repo = await _add_tied_tickets(client, database_name)

        await _assert_one_order_across_pages(partial(repo.list, sort_desc=sort_desc), _by_id(sort_desc))
        await _assert_one_order_across_pages(
            partial(repo.list_by_fields, {"queue": "support"}, sort_desc=sort_desc),
            _by_id(sort_desc),
        )
