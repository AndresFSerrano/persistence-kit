from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

NO_GROUP = UUID("ffffffff-ffff-4fff-bfff-ffffffffffff")


@dataclass(frozen=True, slots=True)
class ChangeEvent:
    """Something changed: which kind of thing, of whom and which one. Never how it is now."""

    topic: str
    group_id: UUID
    reference: str


class EventSubscription(Protocol):
    async def next(self, timeout_seconds: float) -> ChangeEvent | None:
        """The next event, or None when there is none in time. Raises ``EventsCutError`` once it is cut."""
        ...

    async def wait_cut(self) -> None: ...

    def close(self) -> None: ...


class Events(Protocol):
    def start(self) -> None: ...

    def publish(self, topic: str, reference: str, group_id: UUID = NO_GROUP) -> None:
        """Tells a change and never raises. Inside ``transaction()`` it is told only if the transaction commits."""
        ...

    def subscribe(self, topics: Collection[str]) -> EventSubscription: ...

    def cut(self) -> None:
        """Ends every subscription: everyone subscribes again, and reads what may have been missed."""
        ...

    async def aclose(self) -> None: ...
