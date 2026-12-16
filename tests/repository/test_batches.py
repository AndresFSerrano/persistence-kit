from dataclasses import dataclass
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import event
from sqlalchemy.exc import IntegrityError

from persistence_kit import Database
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine
from persistence_kit.repository.transaction import transaction
from persistence_kit.repository_factory.factory.repository_factory import (
    _init_registry,
    _repo_cached,
    get_repo,
    get_repo_view,
)
from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG


@dataclass
class BatchPerson:
    id: UUID
    name: str
    nickname: str | None = None
    active: bool = True


@pytest_asyncio.fixture(params=["sqlite", "memory"])
async def people(request, tmp_path, monkeypatch):
    monkeypatch.setenv("REPO_DATABASE", request.param)
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "kit.db"))
    config = {
        "entity": BatchPerson,
        "collection": f"kit_people_{uuid4().hex[:8]}",
        "unique": {"by_name": "name"},
    }
    monkeypatch.setitem(ENTITY_CONFIG, "batch_person", config)
    for cached in (get_engine, _repo_cached, _init_registry):
        cached.cache_clear()
    yield get_repo("batch_person")
    if request.param == "sqlite":
        await get_engine(Database.SQLITE).dispose()
    for cached in (get_engine, _repo_cached):
        cached.cache_clear()


def _person(name: str) -> BatchPerson:
    return BatchPerson(id=uuid4(), name=name)


@pytest.mark.asyncio
async def test_a_batch_is_added_updated_and_deleted(people):
    rows = [_person(f"person {number}") for number in range(1205)]
    await people.add_many(rows)
    assert await people.count() == 1205

    for row in rows[:3]:
        row.nickname, row.active = "changed", False
    await people.update_many(rows[:3])
    assert await people.get(rows[0].id) == rows[0]
    assert (await people.get(rows[3].id)).nickname is None
    assert await people.count_by_fields({"nickname": "changed", "active": False}) == 3

    await people.delete_many([row.id for row in rows[:1200]])
    assert await people.count() == 5
    assert await people.get(rows[1204].id) == rows[1204]


@pytest.mark.asyncio
async def test_empty_batches_and_deleting_an_unknown_id_change_nothing(people):
    kept = _person("kept")
    await people.add(kept)

    await people.add_many([])
    await people.update_many([])
    await people.delete_many([])
    await people.delete_many([uuid4()])

    assert await people.count() == 1
    assert await people.get(kept.id) == kept


@pytest.mark.asyncio
async def test_a_batch_is_undone_with_its_transaction(people):
    kept = _person("kept")
    await people.add(kept)

    with pytest.raises(RuntimeError):
        async with transaction():
            await people.add_many([_person("one"), _person("two")])
            await people.delete_many([kept.id])
            raise RuntimeError

    assert await people.count() == 1
    assert await people.get(kept.id) == kept


@pytest.mark.asyncio
@pytest.mark.parametrize("people", ["sqlite"], indirect=True)
async def test_a_relational_batch_is_written_whole_or_not_at_all(people):
    with pytest.raises(IntegrityError):
        await people.add_many([_person("same"), _person("same")])

    assert await people.count() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("people", ["sqlite"], indirect=True)
async def test_a_relational_batch_is_one_statement(people):
    await people.count()
    statements = []

    def seen(conn, cursor, statement, parameters, context, executemany):
        statements.append((statement.split()[0], executemany))

    engine = get_engine(Database.SQLITE).sync_engine
    event.listen(engine, "before_cursor_execute", seen)
    rows = [_person(f"person {number}") for number in range(50)]
    await people.add_many(rows)
    await people.update_many(rows)
    await people.delete_many([row.id for row in rows])
    event.remove(engine, "before_cursor_execute", seen)

    assert statements == [("INSERT", True), ("UPDATE", True), ("DELETE", False)]


@pytest.mark.asyncio
async def test_the_repository_with_relations_passes_the_batches(people):
    view = get_repo_view("batch_person")
    rows = [_person("one"), _person("two")]

    await view.add_many(rows)
    rows[0].nickname = "first"
    await view.update_many(rows)
    await view.delete_many([rows[1].id])

    assert await people.count() == 1
    assert (await people.get(rows[0].id)).nickname == "first"
