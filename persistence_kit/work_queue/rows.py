from __future__ import annotations

import hashlib
import re
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import fields
from datetime import datetime, timezone
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy.exc import IntegrityError

from persistence_kit.contracts.repository import Repository
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine
from persistence_kit.repository.transaction import transaction
from persistence_kit.repository.transaction_context import current_transaction, require_transaction
from persistence_kit.settings.constants import Database
from persistence_kit.work_queue.entities import GROUP_FIELD, JOBS_TABLE, QueueJob
from persistence_kit.work_queue.errors import QueueConfigError

ID_BYTES = 16
IDS_PER_QUERY = 1000
SEALED_VALUE = re.compile(r"(?:v1|v2\.[A-Za-z0-9_-]{1,32})\.[A-Za-z0-9_-]{36,}={0,2}")


class Sealer(Protocol):
    """What the queue needs of ``persistence_kit.security.SecretSealer``."""

    def seal(self, plaintext: str, *, context: str) -> str: ...

    def open(self, sealed: str, *, context: str) -> str: ...

    def derive(self, *parts: str, size: int) -> bytes: ...


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def named_id(sealer: Sealer | None, purpose: str, name: str) -> UUID:
    """The id of a name. With a sealer nobody can guess the name back; without one it is a plain digest."""
    if sealer is not None:
        return UUID(bytes=sealer.derive(purpose, name, size=ID_BYTES))
    return UUID(bytes=hashlib.sha256(f"{purpose}\n{name}".encode()).digest()[:ID_BYTES])


@asynccontextmanager
async def savepoint() -> AsyncIterator[None]:
    connection = await require_transaction().connection(get_engine())
    async with connection.begin_nested():
        yield


async def _add_locked(repository: Repository, entity: Any) -> bool:
    async with transaction():
        if await repository.get(entity.id, for_update=True) is not None:
            return False
        await repository.add(entity)
    return True


async def _insert(repository: Repository, database: Database, entity: Any) -> None:
    if database is not Database.POSTGRES or current_transaction() is None:
        await repository.add(entity)
        return
    async with savepoint():
        await repository.add(entity)


async def add_if_missing(repository: Repository, database: Database, entity: Any) -> bool:
    """Adds a row unless its id is taken, also when two do it at once, and never spoils the open transaction."""
    if database is Database.MEMORY:
        return await _add_locked(repository, entity)
    try:
        await _insert(repository, database, entity)
    except IntegrityError:
        if await repository.get(entity.id) is not None:
            return False
        await _insert(repository, database, entity)
    return True


async def delete_in_batches(repository: Repository, criteria: Mapping[str, Any], batches: int) -> None:
    """Deletes what matches without bringing it all at once; the rest waits for the next time."""
    for _ in range(batches):
        rows = await repository.list_by_fields(criteria, limit=IDS_PER_QUERY)
        if rows:
            await repository.delete_many([row.id for row in rows])
        if len(rows) < IDS_PER_QUERY:
            return


class JobRows:
    """The table of the jobs: the column of the group may have another name and what a job carries may be sealed."""

    def __init__(
        self,
        repository: Repository,
        entity: type,
        database: Database,
        group_field: str = GROUP_FIELD,
        sealer: Sealer | None = None,
    ) -> None:
        self._names = {
            found.name: group_field if found.name == GROUP_FIELD else found.name for found in fields(QueueJob)
        }
        missing = set(self._names.values()) - {found.name for found in fields(entity)}
        if missing:
            raise QueueConfigError(f"The entity of the jobs has no {', '.join(sorted(missing))}.")
        self._repository = repository
        self._entity = entity
        self._database = database
        self._group_field = group_field
        self._sealer = sealer

    def _stored(self, job: QueueJob) -> Any:
        return self._entity(**{column: getattr(job, name) for name, column in self._names.items()})

    def _read(self, row: Any) -> QueueJob:
        return QueueJob(**{name: getattr(row, column) for name, column in self._names.items()})

    def _criteria(self, criteria: Mapping[str, Any]) -> dict[str, Any]:
        return {self._names.get(name, name): value for name, value in criteria.items()}

    def _context(self, job: QueueJob) -> str:
        return f"{JOBS_TABLE}:payload:{job.id}"

    def sealed(self, job: QueueJob) -> str:
        if self._sealer is None or not job.payload:
            return job.payload
        return self._sealer.seal(job.payload, context=self._context(job))

    def opened(self, job: QueueJob) -> str:
        """What the job carries; one kept before the queue was sealed is read as it is."""
        if self._sealer is None or SEALED_VALUE.fullmatch(job.payload) is None:
            return job.payload
        return self._sealer.open(job.payload, context=self._context(job))

    async def add(self, job: QueueJob) -> bool:
        job.payload = self.sealed(job)
        return await add_if_missing(self._repository, self._database, self._stored(job))

    async def get(self, job_id: UUID, *, for_update: bool = False) -> QueueJob | None:
        row = await self._repository.get(job_id, for_update=for_update)
        return self._read(row) if row is not None else None

    async def update(self, job: QueueJob) -> None:
        await self._repository.update(self._stored(job))

    async def delete(self, job_id: UUID) -> None:
        await self._repository.delete(job_id)

    async def find(self, criteria: Mapping[str, Any], limit: int, sort_by: str) -> Sequence[QueueJob]:
        rows = await self._repository.list_by_fields(self._criteria(criteria), limit=limit, sort_by=sort_by)
        return [self._read(row) for row in rows]

    async def groups(self, criteria: Mapping[str, Any]) -> list[UUID]:
        found = await self._repository.distinct_values(self._group_field, self._criteria(criteria))
        return [UUID(str(group_id)) for group_id in found]

    async def count(self, criteria: Mapping[str, Any]) -> int:
        return await self._repository.count_by_fields(self._criteria(criteria))

    async def purge(self, criteria: Mapping[str, Any], batches: int) -> None:
        await delete_in_batches(self._repository, self._criteria(criteria), batches)
