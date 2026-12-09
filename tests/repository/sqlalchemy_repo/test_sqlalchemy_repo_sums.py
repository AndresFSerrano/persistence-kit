from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from functools import partial
from typing import Any, Optional, Sequence
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import MetaData
from sqlalchemy.dialects import postgresql

from persistence_kit import Database
from persistence_kit.repository import NonNumericFieldError, QueryError, UnknownFieldError
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_dataclass_mapper import SqlDataclassMapper
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_repo import SqlAlchemyRepository
from persistence_kit.repository.sqlalchemy_repo.table_factory import build_table_from_dataclass
from persistence_kit.repository.transaction import transaction
from persistence_kit.repository_factory.factory.repository_factory import (
    _init_registry,
    _repo_cached,
    get_repo,
    get_repo_view,
)
from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG


class Channel(str, Enum):
    WEB = "web"
    WHATSAPP = "whatsapp"


@dataclass
class SqlUsage:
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


def _usage(number: int, rule: Optional[UUID], model: str, channel: Channel, day: str, *counters: Any) -> SqlUsage:
    messages, tokens, cost = counters
    return SqlUsage(_numbered("b", number), rule, model, channel, day, messages, tokens, cost)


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


@pytest_asyncio.fixture
async def usage(tmp_path, monkeypatch):
    monkeypatch.setenv("REPO_DATABASE", "sqlite")
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "kit.db"))
    config = {"entity": SqlUsage, "collection": f"kit_usage_{uuid4().hex[:8]}"}
    monkeypatch.setitem(ENTITY_CONFIG, "sql_usage", config)
    get_engine.cache_clear()
    _repo_cached.cache_clear()
    _init_registry.cache_clear()
    engine = get_engine(Database.SQLITE)
    repo = get_repo("sql_usage")
    for row in ROWS:
        await repo.add(row)
    yield repo
    await engine.dispose()
    get_engine.cache_clear()
    _repo_cached.cache_clear()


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
    assert isinstance(usage, SqlAlchemyRepository)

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
    assert await usage.count_groups(NOVEMBER, group_by=[]) == 1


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
        await usage.sum_by_fields({"missing": 1}, sums=["messages"])


@pytest.mark.asyncio
async def test_sums_inside_a_transaction_see_its_writes_and_lose_them_on_rollback(usage):
    with pytest.raises(RuntimeError):
        async with transaction():
            await usage.add(_usage(9, RULE_A, "turbo", Channel.WEB, "2026-11-05", 10, 5, 1.0))
            inside = await usage.sum_by_fields(NOVEMBER, sums=["messages"])
            raise RuntimeError("abort")

    assert inside == [{"messages": 28, "row_count": 8}]
    assert await usage.sum_by_fields(NOVEMBER, sums=["messages"]) == [{"messages": 18, "row_count": 7}]


@pytest.mark.asyncio
async def test_the_view_repository_hands_sums_to_the_database_and_refuses_relation_filters(usage):
    view = get_repo_view("sql_usage")

    rows = await view.sum_by_fields(NOVEMBER, sums=["messages"], group_by=["model"], sort_by="messages", sort_desc=True)

    assert rows == [
        {"model": "turbo", "messages": 12, "row_count": 4},
        {"model": "basic", "messages": 5, "row_count": 2},
        {"model": "large", "messages": 1, "row_count": 1},
    ]
    assert await view.count_groups(NOVEMBER, group_by=["model"]) == 3
    with pytest.raises(QueryError, match="field of a relation"):
        await view.sum_by_fields({"rule.name": "x"}, sums=["messages"])
    with pytest.raises(QueryError, match="field of a relation"):
        await view.count_groups({"rule.name": "x"}, group_by=["model"])


class RecordedResult:
    def __init__(self, rows: Sequence[tuple], scalar: Any):
        self._rows = list(rows)
        self._scalar = scalar

    def all(self) -> list[tuple]:
        return list(self._rows)

    def scalar_one(self) -> Any:
        return self._scalar


class RecordingConnection:
    def __init__(self, rows: Sequence[tuple], scalar: Any):
        self._rows = rows
        self._scalar = scalar
        self.statements: list[Any] = []

    async def execute(self, stmt: Any) -> RecordedResult:
        self.statements.append(stmt)
        return RecordedResult(self._rows, self._scalar)

    async def __aenter__(self) -> "RecordingConnection":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> bool:
        return False


class RecordingEngine:
    def __init__(self, rows: Sequence[tuple] = (), scalar: Any = 0):
        self.conn = RecordingConnection(rows, scalar)

    def begin(self) -> RecordingConnection:
        return self.conn


def _recording_repo(engine: RecordingEngine) -> SqlAlchemyRepository:
    table = build_table_from_dataclass(SqlUsage, "usage", MetaData())
    repo = SqlAlchemyRepository[SqlUsage, UUID](engine, SqlDataclassMapper(SqlUsage, table), "sql_usage")
    repo._inited = True
    return repo


def _postgres(stmt: Any) -> str:
    compiled = stmt.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True})
    return " ".join(str(compiled).split())


@pytest.mark.asyncio
async def test_postgres_groups_sums_orders_and_pages_in_one_statement():
    engine = RecordingEngine()

    await _recording_repo(engine).sum_by_fields(
        {"day": {"gte": "2026-11-01"}, "model": ["turbo", "basic"]},
        sums=["tokens", "cost"],
        group_by=["rule_id", "model"],
        sort_by="cost",
        sort_desc=True,
        offset=20,
        limit=10,
    )

    assert len(engine.conn.statements) == 1
    sql = _postgres(engine.conn.statements[0])
    assert sql.startswith("SELECT usage.rule_id, usage.model, coalesce(sum(usage.tokens), 0)")
    assert "coalesce(sum(usage.cost), 0)" in sql.split("FROM")[0]
    assert "count(*)" in sql.split("FROM")[0]
    assert "WHERE usage.day >= '2026-11-01' AND usage.model IN ('turbo', 'basic') GROUP BY" in sql
    assert sql.endswith(
        "GROUP BY usage.rule_id, usage.model "
        "ORDER BY coalesce(sum(usage.cost), 0) DESC, usage.rule_id IS NULL ASC, usage.rule_id DESC, "
        "usage.model IS NULL ASC, usage.model DESC "
        "LIMIT 10 OFFSET 20"
    )


@pytest.mark.asyncio
async def test_postgres_orders_ascending_groups_with_nulls_first_and_can_follow_the_row_count():
    engine = RecordingEngine()
    repo = _recording_repo(engine)

    await repo.sum_by_fields({}, sums=["cost"], group_by=["rule_id"], limit=None)
    await repo.sum_by_fields({}, sums=["cost"], group_by=["rule_id"], sort_by="row_count", limit=None)
    await repo.sum_by_fields({}, sums=["cost"], limit=None)

    unsorted, by_rows, total = (_postgres(stmt) for stmt in engine.conn.statements)
    assert "GROUP BY usage.rule_id ORDER BY usage.rule_id IS NULL DESC, usage.rule_id ASC" in unsorted
    assert "ORDER BY count(*) ASC, usage.rule_id IS NULL DESC, usage.rule_id ASC" in by_rows
    assert "WHERE" not in unsorted
    assert "GROUP BY" not in total
    assert "ORDER BY" not in total


@pytest.mark.asyncio
async def test_postgres_counts_the_distinct_groups_in_one_statement():
    engine = RecordingEngine(scalar=6)

    total = await _recording_repo(engine).count_groups(
        {"day": {"gte": "2026-11-01"}}, group_by=["rule_id", "model"]
    )

    assert total == 6
    assert len(engine.conn.statements) == 1
    sql = _postgres(engine.conn.statements[0])
    assert sql.startswith("SELECT count(*)")
    assert "(SELECT DISTINCT usage.rule_id AS rule_id, usage.model AS model FROM usage" in sql
    assert "WHERE usage.day >= '2026-11-01')" in sql


@pytest.mark.asyncio
async def test_decimals_coming_back_from_the_database_take_the_type_of_the_field():
    engine = RecordingEngine(rows=[(RULE_A, Decimal("12"), None, Decimal("1.50"), 3)])

    rows = await _recording_repo(engine).sum_by_fields({}, sums=SUMS, group_by=["rule_id"])

    assert rows == [{"rule_id": RULE_A, "messages": 12, "tokens": 0, "cost": 1.5, "row_count": 3}]
    assert [type(rows[0][name]) for name in SUMS] == [int, int, float]


@pytest.mark.asyncio
async def test_criteria_that_let_nothing_through_never_reach_the_database():
    engine = RecordingEngine()
    repo = _recording_repo(engine)
    criteria = {"and": [{"model": {"in": []}}, {"rule_id": RULE_A}]}

    assert await repo.sum_by_fields(criteria, sums=["messages"], group_by=["model"]) == []
    assert await repo.sum_by_fields(criteria, sums=["messages"]) == [{"messages": 0, "row_count": 0}]
    assert await repo.count_groups(criteria, group_by=["model"]) == 0
    assert await repo.count_groups(criteria, group_by=[]) == 1
    assert engine.conn.statements == []
