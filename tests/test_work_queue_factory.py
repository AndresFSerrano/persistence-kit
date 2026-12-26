import asyncio
import logging
import subprocess
import sys
from dataclasses import asdict
from uuid import uuid4

import pytest
from pydantic import ValidationError
from queue_lab import BACKENDS, only_postgres, open_lab, until
from sqlalchemy import inspect

from persistence_kit.events import (
    EventsBackend,
    EventsConfigError,
    MemoryEvents,
    PostgresEvents,
    get_events,
    reset_events,
)
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine
from persistence_kit.repository_factory import get_repo, register_entity
from persistence_kit.repository_factory.registry.entity_registry import get_entity_config
from persistence_kit.settings import Database, PersistenceKitSettings
from persistence_kit.work_queue import (
    QueueConfigError,
    QueueWorkerPlace,
    build_queue_worker,
    get_work_queue,
    queue_state,
    watch_queue,
)
from persistence_kit.work_queue.entities import QueueBeat, WorkClaim

SECRET = "a-secret-only-for-the-tests-of-the-queue"
JOB_COLUMNS = {
    "topic", "key_id", "payload", "place", "arrival", "created_at", "run_after", "status",
    "attempts", "failures", "marks", "held_until", "error", "id",
}  # fmt: skip


@pytest.fixture(autouse=True)
def fresh_events():
    reset_events()
    yield
    reset_events()


@pytest.mark.parametrize(
    ("database", "backend", "kind"),
    [
        (Database.MEMORY, None, MemoryEvents),
        (Database.SQLITE, None, MemoryEvents),
        (Database.POSTGRES, None, PostgresEvents),
        (Database.POSTGRES, EventsBackend.MEMORY, MemoryEvents),
        (Database.MONGO, EventsBackend.POSTGRES, PostgresEvents),
    ],
)
@pytest.mark.asyncio
async def test_the_events_follow_the_database_unless_they_are_told(database, backend, kind):
    settings = PersistenceKitSettings(repo_database=database, events_backend=backend)
    assert type(get_events(settings)) is kind
    assert get_events(settings) is get_events(settings)


def test_each_channel_has_its_own_events():
    first = get_events(PersistenceKitSettings(events_channel="one"))
    assert get_events(PersistenceKitSettings(events_channel="two")) is not first
    with pytest.raises(EventsConfigError):
        get_events(PersistenceKitSettings(events_channel=""))


@pytest.mark.parametrize(
    "wrong",
    [
        {"queue_min_slots": 5, "queue_max_slots": 4},
        {"queue_worker": QueueWorkerPlace.OUTSIDE, "repo_database": Database.SQLITE},
        {"repo_database": Database.MONGO},
        {"repo_database": Database.DYNAMODB},
    ],
)
def test_a_queue_that_cannot_work_is_refused(wrong):
    with pytest.raises(QueueConfigError):
        get_work_queue(PersistenceKitSettings(**wrong))


def test_the_wrong_settings_of_the_queue_only_matter_to_who_uses_it():
    assert PersistenceKitSettings(queue_min_slots=5, queue_max_slots=4).queue_min_slots == 5
    with pytest.raises(ValidationError):
        PersistenceKitSettings(queue_group_share=2)


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("group_field", ["group_id", "business_id"])
@pytest.mark.asyncio
async def test_the_configured_worker_attends_with_any_name_for_the_group(
    backend, group_field, tmp_path, monkeypatch
):
    more = {"queue_group_field": group_field, "queue_sealing_secret": SECRET, "queue_round_seconds": 30}
    async with open_lab(backend, tmp_path, monkeypatch, name=group_field, **more) as settings:
        queue, topic, owner, seen = get_work_queue(settings), f"lab-{uuid4().hex}", uuid4(), []
        assert queue is get_work_queue(settings)

        async def attend(job) -> None:
            seen.append((job.group_id, job.payload))

        async def attended() -> bool:
            return (await queue.state(topic)).running == 0 and len(seen) == 2

        await queue.put(topic, "first", "one", group_id=owner)
        [row] = await get_repo("queue_job").list_by_fields({"topic": topic})
        worker, events = build_queue_worker({topic: attend}, settings), get_events(settings)
        events.start()
        worker.start()
        await queue.put(topic, "second", "two", group_id=owner)
        await until(attended, 10)
        await worker.stop()
        await events.aclose()

    assert set(asdict(row)) == JOB_COLUMNS | {group_field}
    assert getattr(row, group_field) == owner and row.payload.startswith("v1.")
    assert sorted(seen) == [(owner, "one"), (owner, "two")]


@only_postgres
@pytest.mark.asyncio
async def test_a_worker_hears_the_job_that_another_process_put(tmp_path, monkeypatch):
    more = {"queue_round_seconds": 30}
    async with open_lab("postgres", tmp_path, monkeypatch, **more) as settings:
        topic, seen, events = f"lab-{uuid4().hex}", asyncio.Event(), get_events(settings)

        async def attend(_job) -> None:
            seen.set()

        worker = build_queue_worker({topic: attend}, settings)
        events.start()
        await asyncio.wait_for(events.listening.wait(), 10)
        worker.start()
        await asyncio.sleep(0.5)
        elsewhere = await asyncio.create_subprocess_exec(sys.executable, "-c", PUT_ONE, topic)
        assert await asyncio.wait_for(elsewhere.wait(), 20) == 0
        await asyncio.wait_for(seen.wait(), 5)
        await worker.stop()
        await events.aclose()


PUT_ONE = """
import asyncio, sys
from persistence_kit.events import get_events
from persistence_kit.work_queue import get_work_queue

async def put() -> None:
    await get_work_queue().put(sys.argv[1], "k", "one")
    await get_events().aclose()

asyncio.run(put())
"""


@pytest.mark.asyncio
async def test_the_tables_are_the_ones_a_service_with_its_own_queue_already_has(tmp_path, monkeypatch):
    async with open_lab("sqlite", tmp_path, monkeypatch, queue_group_field="business_id"):
        async with get_engine(Database.SQLITE).connect() as connection:

            def described(found) -> dict:
                tables = inspect(found)
                return {
                    name: (
                        {column["name"] for column in tables.get_columns(name)},
                        {index["name"]: index["column_names"] for index in tables.get_indexes(name)},
                    )
                    for name in tables.get_table_names()
                }

            tables = await connection.run_sync(described)

    assert tables == {
        "queue_jobs": (
            JOB_COLUMNS | {"business_id"},
            {
                "ix_by_status_business_place_queue_jobs": ["topic", "status", "business_id", "place"],
                "ix_by_status_place_queue_jobs": ["topic", "status", "place"],
                "ix_by_status_arrival_queue_jobs": ["topic", "status", "arrival"],
                "ix_by_key_arrival_queue_jobs": ["topic", "key_id", "arrival"],
            },
        ),
        "queue_beats": ({"id", "topic", "slots", "served", "seen_at"}, {}),
        "work_claims": ({"id", "kind", "holder", "expires_at"}, {}),
    }


@pytest.mark.asyncio
async def test_what_the_application_registered_is_kept_and_a_wrong_entity_is_refused(tmp_path, monkeypatch):
    async with open_lab("memory", tmp_path, monkeypatch):
        assert get_entity_config("work_claim")["entity"] is WorkClaim
        own = {"entity": QueueBeat, "collection": "own"}
        register_entity("queue_job", own)
        with pytest.raises(QueueConfigError, match="payload"):
            get_work_queue(PersistenceKitSettings(queue_attempts=2))
        assert get_entity_config("queue_job") is own


@pytest.mark.asyncio
async def test_the_state_is_told_and_written_in_the_logs(tmp_path, monkeypatch, caplog):
    async with open_lab("memory", tmp_path, monkeypatch) as settings:
        queue = get_work_queue(settings)
        await queue.put("mail", "k", "one")
        [found] = await queue_state(queue, ("mail",))
        with caplog.at_level(logging.INFO, "persistence_kit.work_queue.state"):
            watching = asyncio.create_task(watch_queue(queue, ("mail",), 30))
            await asyncio.sleep(0.05)
            watching.cancel()

    assert asdict(found) == {
        "topic": "mail",
        "waiting": 1,
        "running": 0,
        "failed": 0,
        "oldest_seconds": 0,
        "served_last_minute": 0,
        "slots": 0,
        "workers": 0,
    }
    [record] = caplog.records
    assert (record.message, record.topic, record.waiting) == ("queue_state", "mail", 1)


@pytest.mark.parametrize("module", ["persistence_kit.work_queue", "persistence_kit.events"])
def test_the_package_loads_no_provider_nor_optional_dependency(module):
    code = (
        f"import sys, {module}; "
        "print([name for name in ('fastapi', 'starlette', 'httpx', 'httpx2', 'jwt', 'boto3', 'cryptography', "
        "'persistence_kit.work_queue.repository_queue', 'persistence_kit.events.postgres') if name in sys.modules])"
    )
    result = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)
    assert result.stdout.strip() == "[]"


def test_without_the_extra_the_message_names_it():
    code = (
        "import sys; sys.modules['starlette.responses'] = None\n"
        "from persistence_kit import events\n"
        "try:\n    events.EventStream\nexcept ModuleNotFoundError as error:\n    print(error)"
    )
    result = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)
    assert "persistence-kit[api]" in result.stdout
