import operator
import os
import uuid
from dataclasses import dataclass
from enum import Enum
from functools import partial
from typing import Any, Mapping, Optional
from uuid import UUID

import pytest
import pytest_asyncio
from motor.motor_asyncio import AsyncIOMotorClient

from persistence_kit.repository import NonNumericFieldError, QueryError, UnknownFieldError
from persistence_kit.repository.mongo_repo.mongo_mapper import DataclassMapper
from persistence_kit.repository.mongo_repo.mongo_repo import MongoRepository

MONGO_DSN = os.environ.get("PERSISTENCE_KIT_TEST_MONGO_DSN", "")

needs_real_mongo = pytest.mark.skipif(
    not MONGO_DSN,
    reason="Set PERSISTENCE_KIT_TEST_MONGO_DSN to run the grouped sums against a real Mongo",
)


class Channel(str, Enum):
    WEB = "web"
    WHATSAPP = "whatsapp"


@dataclass
class Usage:
    id: UUID
    rule_id: Optional[UUID]
    model: str
    channel: Channel
    day: str
    messages: int
    tokens: Optional[int]
    cost: float


def _numbered(prefix: str, number: int) -> UUID:
    return UUID(f"{prefix * 8}-0000-0000-0000-{number:012d}")


RULE_A, RULE_B, RULE_C = _numbered("a", 1), _numbered("a", 2), _numbered("a", 3)


def _usage(number: int, rule: Optional[UUID], model: str, channel: Channel, day: str, *counters: Any) -> Usage:
    messages, tokens, cost = counters
    return Usage(_numbered("b", number), rule, model, channel, day, messages, tokens, cost)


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


def _is_in(value: Any, options: list) -> bool:
    return value in options


COMPARISONS = {
    "$gte": operator.ge,
    "$gt": operator.gt,
    "$lte": operator.le,
    "$lt": operator.lt,
    "$eq": operator.eq,
    "$ne": operator.ne,
    "$in": _is_in,
}


def _matches(doc: Mapping[str, Any], query: Mapping[str, Any]) -> bool:
    for key, expected in query.items():
        if key == "$or":
            if not any(_matches(doc, branch) for branch in expected):
                return False
        elif key == "$and":
            if not all(_matches(doc, branch) for branch in expected):
                return False
        elif isinstance(expected, dict):
            if not all(COMPARISONS[name](doc.get(key), operand) for name, operand in expected.items()):
                return False
        elif doc.get(key) != expected:
            return False
    return True


def _evaluate(doc: Mapping[str, Any], expression: Any) -> Any:
    if isinstance(expression, dict):
        source, fallback = expression["$ifNull"]
        value = _evaluate(doc, source)
        return fallback if value is None else value
    if isinstance(expression, str) and expression.startswith("$"):
        return doc.get(expression[1:])
    return expression


def _match(docs: list[dict], query: Mapping[str, Any]) -> list[dict]:
    return [doc for doc in docs if _matches(doc, query)]


def _group(docs: list[dict], spec: Mapping[str, Any]) -> list[dict]:
    sums = {name: accumulator["$sum"] for name, accumulator in spec.items() if name != "_id"}
    groups: dict[Any, dict] = {}
    for doc in docs:
        group_id = spec["_id"] and {name: _evaluate(doc, source) for name, source in spec["_id"].items()}
        key = tuple(group_id.values()) if group_id else None
        group = groups.setdefault(key, {"_id": group_id, **dict.fromkeys(sums, 0)})
        for name, source in sums.items():
            value = _evaluate(doc, source)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                group[name] += value
    return list(groups.values())[::-1]


def _sort_key(doc: Mapping[str, Any], *, path: str) -> tuple:
    value: Any = doc
    for part in path.split("."):
        value = value[part]
    return (0,) if value is None else (1, value)


def _sort(docs: list[dict], spec: Mapping[str, int]) -> list[dict]:
    ordered = list(docs)
    for path, direction in reversed(list(spec.items())):
        ordered.sort(key=partial(_sort_key, path=path), reverse=direction == -1)
    return ordered


def _skip(docs: list[dict], count: int) -> list[dict]:
    return docs[count:]


def _limit(docs: list[dict], count: int) -> list[dict]:
    if count <= 0:
        raise ValueError("the limit must be positive")
    return docs[:count]


def _count(docs: list[dict], name: str) -> list[dict]:
    return [{name: len(docs)}] if docs else []


STAGES = {"$match": _match, "$group": _group, "$sort": _sort, "$skip": _skip, "$limit": _limit, "$count": _count}


def _stored(value: Any) -> Any:
    return value.value if isinstance(value, Enum) else value


class AggregateCursor:
    def __init__(self, docs: list[dict]):
        self._docs = docs

    async def to_list(self, length: Optional[int] = None) -> list[dict]:
        return list(self._docs)


class AggregatingCollection:
    def __init__(self) -> None:
        self.docs: list[dict] = []
        self.pipelines: list[list[dict]] = []

    async def insert_one(self, doc: Mapping[str, Any]) -> None:
        self.docs.append({key: _stored(value) for key, value in doc.items()})

    async def find_one(self, query: Mapping[str, Any]) -> Optional[dict]:
        return next(iter(_match(self.docs, query)), None)

    def aggregate(self, pipeline: list[dict]) -> AggregateCursor:
        self.pipelines.append(pipeline)
        docs = list(self.docs)
        for stage in pipeline:
            for name, spec in stage.items():
                docs = STAGES[name](docs, spec)
        return AggregateCursor(docs)


class FakeDb:
    def __init__(self, collection: AggregatingCollection):
        self._collection = collection

    def __getitem__(self, name: str) -> AggregatingCollection:
        return self._collection


async def _fake_usage() -> tuple[MongoRepository, AggregatingCollection]:
    collection = AggregatingCollection()
    repo = MongoRepository[Usage, UUID](FakeDb(collection), DataclassMapper(Usage, "usage"))
    for row in ROWS:
        await repo.add(row)
    return repo, collection


@pytest_asyncio.fixture(params=["fake", pytest.param("real", marks=needs_real_mongo)])
async def usage(request):
    if request.param == "fake":
        repo, _ = await _fake_usage()
        yield repo
        return
    database_name = f"pk_sums_test_{uuid.uuid4().hex[:12]}"
    client = AsyncIOMotorClient(MONGO_DSN, uuidRepresentation="standard")
    try:
        repo = MongoRepository[Usage, UUID](client[database_name], DataclassMapper(Usage, "usage"))
        for row in ROWS:
            await repo.add(row)
        yield repo
    finally:
        await client.drop_database(database_name)
        client.close()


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
async def test_sums_grouped_by_one_field_over_a_range_of_dates(usage):
    rows = await usage.sum_by_fields(NOVEMBER, sums=SUMS, group_by=["rule_id"])

    assert rows == [
        {"rule_id": None, "messages": 2, "tokens": 20, "cost": 0.25, "row_count": 1},
        {"rule_id": RULE_A, "messages": 6, "tokens": 140, "cost": 1.0, "row_count": 3},
        {"rule_id": RULE_B, "messages": 9, "tokens": 70, "cost": 1.25, "row_count": 2},
        {"rule_id": RULE_C, "messages": 1, "tokens": 0, "cost": 0.0, "row_count": 1},
    ]
    assert await usage.count_groups(NOVEMBER, group_by=["rule_id"]) == 4


@pytest.mark.asyncio
async def test_sums_grouped_by_two_fields_keep_their_types(usage):
    rows = await usage.sum_by_fields(NOVEMBER, sums=SUMS, group_by=["rule_id", "model"], sort_by="cost", sort_desc=True)

    assert rows[0] == {"rule_id": RULE_B, "model": "turbo", "messages": 5, "tokens": 60, "cost": 0.75, "row_count": 1}
    assert rows[1] == {"rule_id": RULE_A, "model": "turbo", "messages": 5, "tokens": 100, "cost": 0.75, "row_count": 2}
    assert _keys(rows) == BY_COST_DESC
    for row in rows:
        assert [type(row[name]) for name in (*SUMS, "row_count")] == [int, int, float, int]
        assert row["rule_id"] is None or type(row["rule_id"]) is UUID


@pytest.mark.asyncio
@pytest.mark.parametrize("sort_desc", [False, True])
async def test_pages_over_groups_that_tie_on_a_sum_never_repeat_nor_skip_a_group(usage, sort_desc):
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
async def test_groups_follow_a_grouped_field_or_the_number_of_rows(usage):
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
async def test_without_groups_there_is_one_total_row(usage):
    november = await usage.sum_by_fields(NOVEMBER, sums=SUMS)
    everything = await usage.sum_by_fields({}, sums=SUMS)

    assert november == [{"messages": 18, "tokens": 230, "cost": 2.5, "row_count": 7}]
    assert everything == [{"messages": 27, "tokens": 320, "cost": 4.0, "row_count": 8}]
    assert await usage.sum_by_fields(NOVEMBER, sums=SUMS, offset=1) == []
    assert await usage.sum_by_fields(NOVEMBER, sums=SUMS, limit=0) == []
    assert await usage.sum_by_fields(NOVEMBER, sums=SUMS, group_by=["model"], limit=0) == []
    assert await usage.count_groups(NOVEMBER, group_by=[]) == 1
    assert await usage.count_groups({}, group_by=["id"]) == 8


@pytest.mark.asyncio
async def test_list_filters_and_logical_groups_choose_the_rows(usage):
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
async def test_nothing_matching_gives_no_groups_and_a_total_row_of_zeros(usage):
    zeros = [{"messages": 0, "tokens": 0, "cost": 0.0, "row_count": 0}]

    for criteria in ({"model": "none"}, {"and": [{"model": {"in": []}}, {"rule_id": RULE_A}]}, {"model": []}):
        assert await usage.sum_by_fields(criteria, sums=SUMS, group_by=["rule_id"]) == []
        assert await usage.count_groups(criteria, group_by=["rule_id"]) == 0
        total = await usage.sum_by_fields(criteria, sums=SUMS)
        assert total == zeros
        assert [type(value) for value in total[0].values()] == [int, int, float, int]


@pytest.mark.asyncio
async def test_an_enum_group_comes_back_as_its_stored_value(usage):
    rows = await usage.sum_by_fields(NOVEMBER, sums=["messages"], group_by=["channel"])

    assert rows == [
        {"channel": "web", "messages": 10, "row_count": 4},
        {"channel": "whatsapp", "messages": 8, "row_count": 3},
    ]
    assert [type(row["channel"]) for row in rows] == [str, str]
    assert type((await usage.get(ROWS[0].id)).channel) is str


@pytest.mark.asyncio
async def test_fields_that_cannot_be_used_are_refused(usage):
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
async def test_mongo_is_sent_one_pipeline_that_matches_groups_sorts_and_pages():
    repo, collection = await _fake_usage()

    await repo.sum_by_fields(
        NOVEMBER, sums=["cost"], group_by=["rule_id", "id"], sort_by="cost", sort_desc=True, offset=2, limit=2
    )

    assert len(collection.pipelines) == 1
    match, group, sort, skip, limit = collection.pipelines[0]
    assert match == {"$match": {"day": {"$gte": "2026-11-01", "$lte": "2026-11-30"}}}
    assert group == {
        "$group": {
            "_id": {"group_0": {"$ifNull": ["$rule_id", None]}, "group_1": {"$ifNull": ["$_id", None]}},
            "sum_0": {"$sum": "$cost"},
            "row_count": {"$sum": 1},
        }
    }
    assert list(sort["$sort"].items()) == [("sum_0", -1), ("_id.group_0", -1), ("_id.group_1", -1)]
    assert (skip, limit) == ({"$skip": 2}, {"$limit": 2})


@pytest.mark.asyncio
async def test_mongo_pipelines_leave_out_the_stages_that_are_not_needed():
    repo, collection = await _fake_usage()

    await repo.sum_by_fields({}, sums=["cost"], group_by=["model"], sort_by="model", limit=None)
    await repo.sum_by_fields({}, sums=["cost"])
    await repo.count_groups(NOVEMBER, group_by=["model"])

    grouped, total, counted = collection.pipelines
    assert [list(stage)[0] for stage in grouped] == ["$group", "$sort"]
    assert grouped[1] == {"$sort": {"_id.group_0": 1}}
    assert total == [{"$group": {"_id": None, "sum_0": {"$sum": "$cost"}, "row_count": {"$sum": 1}}}]
    assert [list(stage)[0] for stage in counted] == ["$match", "$group", "$count"]
    assert counted[1] == {"$group": {"_id": {"group_0": {"$ifNull": ["$model", None]}}}}


@pytest.mark.asyncio
async def test_criteria_that_let_nothing_through_never_reach_mongo():
    repo, collection = await _fake_usage()
    criteria = {"and": [{"model": {"in": []}}, {"rule_id": RULE_A}]}

    assert await repo.sum_by_fields(criteria, sums=["messages"], group_by=["model"]) == []
    assert await repo.sum_by_fields(criteria, sums=["messages"]) == [{"messages": 0, "row_count": 0}]
    assert await repo.count_groups(criteria, group_by=["model"]) == 0
    assert await repo.count_groups(criteria, group_by=[]) == 1
    assert collection.pipelines == []
