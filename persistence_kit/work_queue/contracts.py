from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol
from uuid import UUID

from persistence_kit.events.contracts import NO_GROUP


@dataclass(frozen=True, slots=True)
class QueueRules:
    max_attempts: int = 5
    first_wait_seconds: float = 3.0
    wait_factor: float = 3.0
    max_wait_seconds: float = 300.0
    held_seconds: float = 60.0
    max_age_hours: float = 24.0
    failed_days: float = 7.0


@dataclass(frozen=True, slots=True)
class WorkerRules:
    min_slots: int = 4
    max_slots: int = 20
    group_share: float = 0.8
    slow_seconds: float = 25.0
    round_seconds: float = 2.0
    stop_seconds: float = 8.0


@dataclass(slots=True)
class TakenJob:
    """A job in the hands of a worker. ``marks`` counts how many times its unrepeatable step was started."""

    id: UUID
    topic: str
    key_id: UUID
    group_id: UUID
    payload: str
    attempt: int
    marks: int = 0


@dataclass(frozen=True, slots=True)
class Taking:
    """What a worker got, and whether there was more it could not take now."""

    jobs: list[TakenJob] = field(default_factory=list)
    more: bool = False


@dataclass(frozen=True, slots=True)
class JobDone:
    """How a handler ended: ``strained`` asks for fewer slots and ``after`` runs once the job is out of the queue."""

    strained: bool = False
    after: Callable[[], Awaitable[None]] | None = None


JobHandler = Callable[[TakenJob], Awaitable[JobDone | None]]


@dataclass(frozen=True, slots=True)
class TopicState:
    topic: str
    waiting: int = 0
    running: int = 0
    failed: int = 0
    oldest_seconds: int = 0
    served_last_minute: int = 0
    slots: int = 0
    workers: int = 0


class WorkQueue(Protocol):
    """Jobs kept until a worker attends them: those of one key run one at a time and in order."""

    @property
    def held_seconds(self) -> float:
        """How long a taken job is held without ``extend`` before another worker may take it."""
        ...

    async def put(
        self,
        topic: str,
        key: str,
        payload: str,
        *,
        dedup_id: str | None = None,
        group_id: UUID = NO_GROUP,
        priority: int = 0,
        run_after: datetime | None = None,
    ) -> bool:
        """Keeps a job; False when one with the same ``dedup_id`` is already in the queue."""
        ...

    async def take(self, topic: str, limit: int, running: Mapping[UUID, int], most_per_group: int) -> Taking: ...

    async def extend(self, job: TakenJob) -> bool: ...

    async def mark(self, job: TakenJob) -> None:
        """Counts a step that must not be repeated, before it is done; raises ``JobLostError`` to who lost the job."""
        ...

    async def finish(self, job: TakenJob) -> bool: ...

    async def fail(self, job: TakenJob, error: str, again: bool = True, counted: bool = True) -> float | None:
        """The seconds until the next attempt, or None if there is not another one."""
        ...

    async def release(self, job: TakenJob) -> None: ...

    async def beat(self, topic: str, worker: str, slots: int, served: int) -> None: ...

    async def leave(self, topic: str, worker: str) -> None: ...

    async def state(self, topic: str) -> TopicState: ...

    async def purge(self) -> None: ...

    def add_listener(self, act: Callable[[], None]) -> None:
        """Something to run each time a job arrives, once it is saved."""
        ...

    def remove_listener(self, act: Callable[[], None]) -> None: ...
