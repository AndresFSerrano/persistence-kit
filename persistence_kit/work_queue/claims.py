from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from persistence_kit.contracts.repository import Repository
from persistence_kit.repository.transaction import transaction
from persistence_kit.settings.constants import Database
from persistence_kit.work_queue.entities import WorkClaim
from persistence_kit.work_queue.rows import Sealer, add_if_missing, named_id, utc_now

CLAIM_PURPOSE = "work-claim"
WRITE_LOCK = UUID(int=0)
HELD_SECONDS = 60.0
NAME_SEPARATOR = ":"

logger = logging.getLogger(__name__)


class WorkClaims:
    """Names held with a lease that expires, so what a dead process held can be taken by another.

    SQLite does not lock rows: there a delete that finds nothing takes the lock of the whole file before reading.
    """

    def __init__(
        self,
        repository: Repository[WorkClaim, UUID],
        database: Database,
        sealer: Sealer | None = None,
        holder: str | None = None,
        held_seconds: float = HELD_SECONDS,
        now: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repository = repository
        self._database = database
        self._sealer = sealer
        self._holder = holder or uuid4().hex
        self._held_seconds = held_seconds
        self._now = now

    def _claim_of(self, name: str) -> WorkClaim:
        return WorkClaim(named_id(self._sealer, CLAIM_PURPOSE, name), name.partition(NAME_SEPARATOR)[0])

    def _expiry(self) -> str:
        return (self._now() + timedelta(seconds=self._held_seconds)).isoformat()

    def _is_free(self, claim: WorkClaim) -> bool:
        if claim.holder is None:
            return True
        return claim.expires_at is not None and datetime.fromisoformat(claim.expires_at) <= self._now()

    async def _locked(self, claim_id: UUID) -> WorkClaim | None:
        if self._database is Database.SQLITE:
            await self._repository.delete(WRITE_LOCK)
        return await self._repository.get(claim_id, for_update=True)

    async def take(self, name: str) -> bool:
        fresh = self._claim_of(name)
        fresh.holder, fresh.expires_at = self._holder, self._expiry()
        async with transaction():
            claim = await self._locked(fresh.id)
            if claim is not None:
                if not self._is_free(claim):
                    return False
                await self._repository.update(fresh)
                return True
            if self._database is not Database.POSTGRES:
                await self._repository.add(fresh)
                return True
        return await add_if_missing(self._repository, self._database, fresh)

    async def extend(self, name: str) -> bool:
        async with transaction():
            claim = await self._mine(name)
            if claim is None:
                return False
            claim.expires_at = self._expiry()
            await self._repository.update(claim)
        return True

    async def free(self, name: str) -> None:
        async with transaction():
            claim = await self._mine(name)
            if claim is not None:
                await self._repository.delete(claim.id)

    async def is_mine(self, name: str) -> bool:
        return await self._mine(name) is not None

    async def _mine(self, name: str) -> WorkClaim | None:
        claim = await self._locked(self._claim_of(name).id)
        return claim if claim is not None and claim.holder == self._holder else None
