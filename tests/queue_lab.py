import asyncio
import logging
import os
import time
from collections import Counter, defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy.engine import make_url

from persistence_kit.bootstrap import run_startup_bootstrap
from persistence_kit.events import reset_events
from persistence_kit.repository.sqlalchemy_repo import table_factory
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine
from persistence_kit.repository_factory import get_repo
from persistence_kit.repository_factory.factory import repository_factory
from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG, get_entity_config
from persistence_kit.settings import Database, PersistenceKitSettings
from persistence_kit.work_queue import (
    QUEUE_ENTITY_KEYS,
    JobRows,
    QueueRules,
    QueueWorker,
    RepositoryWorkQueue,
    TakenJob,
    WorkClaims,
    WorkerRules,
    open_work_queue,
    reset_work_queue,
)

POSTGRES_DSN = os.environ.get("PERSISTENCE_KIT_TEST_POSTGRES_DSN")
only_postgres = pytest.mark.skipif(not POSTGRES_DSN, reason="PERSISTENCE_KIT_TEST_POSTGRES_DSN is not set")
BACKENDS = ["memory", "sqlite", pytest.param("postgres", marks=only_postgres)]
TABLES = ("queue_jobs", "queue_beats", "work_claims")
FAST = QueueRules(max_attempts=3, first_wait_seconds=0.05, wait_factor=1, held_seconds=60)
SLOTS = WorkerRules(min_slots=4, max_slots=8, round_seconds=0.05, stop_seconds=5)


async def _postgres_database(name: str) -> str:
    """The address of a database of these tests, created if it is missing."""
    url = make_url(POSTGRES_DSN)
    server = await asyncpg.connect(url.set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        if not await server.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", name):
            await server.execute(f'CREATE DATABASE "{name}"')
    finally:
        await server.close()
    return url.set(database=name).render_as_string(hide_password=False)


def _forget() -> None:
    reset_work_queue()
    reset_events()
    repository_factory._repo_cached.cache_clear()
    get_engine.cache_clear()
    for key in QUEUE_ENTITY_KEYS:
        ENTITY_CONFIG.pop(key, None)
    for name in TABLES:
        if name in table_factory.metadata.tables:
            table_factory.metadata.remove(table_factory.metadata.tables[name])


@asynccontextmanager
async def open_lab(
    backend: str, folder: Path, monkeypatch: pytest.MonkeyPatch, name: str = "queue", **settings: object
) -> AsyncIterator[PersistenceKitSettings]:
    """The tables of the queue in one backend, with nothing left from the previous test."""
    _forget()
    monkeypatch.setenv("REPO_DATABASE", backend)
    monkeypatch.setenv("SQLITE_PATH", str(folder / f"{name}.db"))
    if backend == Database.POSTGRES.value:
        worker = os.environ.get("PYTEST_XDIST_WORKER", "main")
        monkeypatch.setenv("POSTGRES_DSN", await _postgres_database(f"kit_{name}_{worker}"))
    found = PersistenceKitSettings(**settings)

    async def open_tables() -> None:
        await open_work_queue(found)

    await run_startup_bootstrap(found, logging.getLogger(__name__), open_tables)
    try:
        yield found
    finally:
        if backend != Database.MEMORY.value:
            await get_engine(*([Database.SQLITE] if backend == Database.SQLITE.value else [])).dispose()
        _forget()


def lab_queue(rules: QueueRules = FAST, sealer=None, group_field: str = "group_id", **more) -> RepositoryWorkQueue:
    """A queue as another process would have it: same tables, its own claims."""
    database = PersistenceKitSettings().repo_database
    return RepositoryWorkQueue(
        JobRows(get_repo("queue_job"), get_entity_config("queue_job")["entity"], database, group_field, sealer),
        get_repo("queue_beat"),
        WorkClaims(get_repo("work_claim"), database, sealer, uuid4().hex, rules.held_seconds, **more),
        rules,
        sealer,
        **more,
    )


def lab_worker(queue: RepositoryWorkQueue, topic: str, handler, rules: WorkerRules = SLOTS) -> QueueWorker:
    return QueueWorker(queue, {topic: handler}, rules)


async def until(true, seconds: float = 20) -> None:
    ends = time.monotonic() + seconds
    while not await true():
        assert time.monotonic() < ends, "it did not happen in time"
        await asyncio.sleep(0.1)


async def emptied(topic: str, seconds: float = 20) -> None:
    async def nothing_left() -> bool:
        return await get_repo("queue_job").count_by_fields({"topic": topic, "status": ["waiting", "taken"]}) == 0

    await until(nothing_left, seconds)


class Diary:
    """Attends jobs written as «key/number» and remembers what ran, in what order and what overlapped."""

    def __init__(self, seconds: float = 0.02) -> None:
        self.seconds = seconds
        self.seen: dict[str, list[int]] = defaultdict(list)
        self.running: Counter[str] = Counter()
        self.groups: Counter[UUID] = Counter()
        self.overlapped = False
        self.most = 0
        self.most_of: Counter[UUID] = Counter()

    async def __call__(self, job: TakenJob) -> None:
        key, _, number = job.payload.partition("/")
        self.overlapped = self.overlapped or self.running[key] > 0
        self.running[key] += 1
        self.groups[job.group_id] += 1
        self.most = max(self.most, sum(self.running.values()))
        self.most_of[job.group_id] = max(self.most_of[job.group_id], self.groups[job.group_id])
        try:
            await asyncio.sleep(self.seconds)
            self.seen[key].append(int(number))
        finally:
            self.running[key] -= 1
            self.groups[job.group_id] -= 1
