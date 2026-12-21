from dataclasses import dataclass, field
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

import persistence_kit.repository_factory.registry.cascade as cascade
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine
from persistence_kit.repository_factory.factory.repository_factory import (
    _init_registry,
    _repo_cached,
    get_repo,
)
from persistence_kit.repository_factory.registry.cascade import cascade_children_of
from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG
from persistence_kit.settings.constants import Database


@dataclass
class School:
    name: str
    id: UUID = field(default_factory=uuid4)


@dataclass
class Board:
    school_id: UUID
    code: str
    id: UUID = field(default_factory=uuid4)


@dataclass
class Panel:
    board_id: UUID
    title: str
    id: UUID = field(default_factory=uuid4)


@dataclass
class Note:
    board_code: str
    text: str
    id: UUID = field(default_factory=uuid4)


@dataclass
class Device:
    board_id: UUID
    serial: str
    id: UUID = field(default_factory=uuid4)


@dataclass
class Ring:
    other_id: UUID | None
    id: UUID = field(default_factory=uuid4)


def _belongs(local_field: str, target: str, by: str = "id", on_delete: str | None = None) -> dict:
    relation = {"local_field": local_field, "target": target, "by": by, "many": False}
    if on_delete:
        relation["on_delete"] = on_delete
    return relation


def _register(monkeypatch, suffix: str) -> None:
    configs = {
        "school": {"entity": School, "collection": f"schools_{suffix}"},
        "board": {
            "entity": Board,
            "collection": f"boards_{suffix}",
            "unique": {"code": "code"},
            "relations": {"school": _belongs("school_id", "school", on_delete="cascade")},
        },
        "panel": {
            "entity": Panel,
            "collection": f"panels_{suffix}",
            "relations": {"board": _belongs("board_id", "board", on_delete="cascade")},
        },
        "note": {
            "entity": Note,
            "collection": f"notes_{suffix}",
            "relations": {"board": _belongs("board_code", "board", by="code", on_delete="cascade")},
        },
        "device": {
            "entity": Device,
            "collection": f"devices_{suffix}",
            "relations": {"board": _belongs("board_id", "board")},
        },
    }
    for key, config in configs.items():
        monkeypatch.setitem(ENTITY_CONFIG, key, config)


def _clear_caches() -> None:
    _repo_cached.cache_clear()
    _init_registry.cache_clear()
    get_engine.cache_clear()


@pytest_asyncio.fixture(params=["memory", "sqlite"])
async def lab(request, tmp_path, monkeypatch):
    for key in list(ENTITY_CONFIG):
        monkeypatch.delitem(ENTITY_CONFIG, key)
    monkeypatch.setenv("REPO_DATABASE", request.param)
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "kit.db"))
    _register(monkeypatch, uuid4().hex[:8])
    _clear_caches()
    yield request.param
    if request.param == "sqlite":
        await get_engine(Database.SQLITE).dispose()
    _clear_caches()


async def _a_board(code: str = "B-1") -> tuple[School, Board]:
    school = School(name="I.E. Demo")
    board = Board(school_id=school.id, code=code)
    await get_repo("school").add(school)
    await get_repo("board").add(board)
    return school, board


async def _rows(key: str) -> list:
    return list(await get_repo(key).list(limit=100))


@pytest.mark.asyncio
async def test_deleting_a_parent_takes_the_children_that_cascade(lab):
    _, board = await _a_board()
    _, other = await _a_board("B-2")
    await get_repo("panel").add(Panel(board_id=board.id, title="Temperatura"))
    await get_repo("panel").add(Panel(board_id=board.id, title="Humedad"))
    kept = Panel(board_id=other.id, title="Luz")
    await get_repo("panel").add(kept)
    await get_repo("note").add(Note(board_code=board.code, text="Ventana abierta"))
    device = Device(board_id=board.id, serial="LAB-001")
    await get_repo("device").add(device)

    await get_repo("board").delete(board.id)

    assert [panel.id for panel in await _rows("panel")] == [kept.id]
    assert await _rows("note") == []
    assert [item.id for item in await _rows("device")] == [device.id]
    assert [item.id for item in await _rows("board")] == [other.id]


@pytest.mark.asyncio
async def test_the_cascade_goes_down_every_level(lab):
    school, board = await _a_board()
    await get_repo("panel").add(Panel(board_id=board.id, title="Temperatura"))
    await get_repo("note").add(Note(board_code=board.code, text="Ventana abierta"))

    await get_repo("school").delete(school.id)

    assert await _rows("board") == []
    assert await _rows("panel") == []
    assert await _rows("note") == []


@pytest.mark.asyncio
async def test_deleting_many_parents_takes_all_their_children(lab):
    _, first = await _a_board("B-1")
    _, second = await _a_board("B-2")
    for board in (first, second):
        await get_repo("panel").add(Panel(board_id=board.id, title="Temperatura"))

    await get_repo("board").delete_many([first.id, second.id])

    assert await _rows("panel") == []


@pytest.mark.asyncio
async def test_children_are_found_page_by_page(lab, monkeypatch):
    monkeypatch.setattr(cascade, "_PAGE", 2)
    _, board = await _a_board()
    for number in range(5):
        await get_repo("panel").add(Panel(board_id=board.id, title=f"Panel {number}"))

    await get_repo("board").delete(board.id)

    assert await _rows("panel") == []


@pytest.mark.asyncio
async def test_many_parents_are_looked_up_in_batches(lab, monkeypatch):
    monkeypatch.setattr(cascade, "_PAGE", 2)
    boards = [(await _a_board(f"B-{number}"))[1] for number in range(5)]
    for board in boards:
        for number in range(3):
            await get_repo("panel").add(Panel(board_id=board.id, title=f"Panel {number}"))

    await get_repo("board").delete_many([board.id for board in boards])

    assert await _rows("board") == []
    assert await _rows("panel") == []


@pytest.mark.asyncio
async def test_a_parent_without_cascading_children_deletes_as_before(lab):
    device = Device(board_id=uuid4(), serial="LAB-001")
    await get_repo("device").add(device)

    await get_repo("device").delete(device.id)

    assert await _rows("device") == []
    assert getattr(get_repo("device"), "_before_delete") is None


@pytest.mark.asyncio
async def test_two_entities_that_cascade_into_each_other_stop(monkeypatch):
    for key in list(ENTITY_CONFIG):
        monkeypatch.delitem(ENTITY_CONFIG, key)
    monkeypatch.setenv("REPO_DATABASE", "memory")
    monkeypatch.setitem(
        ENTITY_CONFIG,
        "ring",
        {
            "entity": Ring,
            "collection": "rings",
            "relations": {"other": _belongs("other_id", "ring", on_delete="cascade")},
        },
    )
    _clear_caches()
    first = Ring(other_id=None)
    second = Ring(other_id=first.id)
    first.other_id = second.id
    await get_repo("ring").add(first)
    await get_repo("ring").add(second)

    await get_repo("ring").delete(first.id)

    assert await _rows("ring") == []
    _clear_caches()


@pytest.mark.parametrize(
    ("relation", "message"),
    [
        (_belongs("board_id", "board", on_delete="set_null"), "use 'cascade' or 'restrict'"),
        (
            {"local_field": "id", "target": "board", "through": "pivot", "on_delete": "cascade"},
            "only a relation that keeps the parent",
        ),
        (
            {"local_field": "board_ids", "target": "board", "many": True, "on_delete": "cascade"},
            "it holds many parents",
        ),
    ],
)
def test_a_cascade_that_cannot_work_is_refused(monkeypatch, relation, message):
    for key in list(ENTITY_CONFIG):
        monkeypatch.delitem(ENTITY_CONFIG, key)
    monkeypatch.setitem(
        ENTITY_CONFIG, "panel", {"entity": Panel, "collection": "panels", "relations": {"board": relation}}
    )

    with pytest.raises(ValueError, match=message):
        cascade_children_of("board")


@pytest.mark.asyncio
async def test_a_parent_that_cannot_go_keeps_its_children(lab, monkeypatch):
    if lab != "sqlite":
        pytest.skip("only the relational repositories undo a failed delete")
    _, board = await _a_board()
    panel = Panel(board_id=board.id, title="Temperatura")
    await get_repo("panel").add(panel)
    boards = get_repo("board")

    async def refuse(entity_id):
        raise RuntimeError("the database refused")

    monkeypatch.setattr(boards, "_delete_one", refuse)

    with pytest.raises(RuntimeError):
        await boards.delete(board.id)

    assert [item.id for item in await _rows("panel")] == [panel.id]
