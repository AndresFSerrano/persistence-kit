import asyncio
import logging
from collections.abc import Collection, Iterable
from contextvars import Context
from functools import partial
from uuid import UUID

from persistence_kit.events.contracts import NO_GROUP, ChangeEvent
from persistence_kit.events.errors import EventsCutError
from persistence_kit.repository.transaction_context import defer_until_commit

GATHER_SECONDS = 0.2
SUBSCRIBER_LIMIT = 5000

logger = logging.getLogger(__name__)


class MemorySubscription:
    """The queue of one listener. An event already waiting is not repeated, and a full queue ends the subscription."""

    def __init__(self, topics: Collection[str], listeners: "set[MemorySubscription]", limit: int) -> None:
        self.topics = frozenset(topics)
        self._listeners = listeners
        self._limit = limit
        self._waiting: dict[ChangeEvent, None] = {}
        self._arrived = asyncio.Event()
        self._cut = asyncio.Event()

    def offer(self, event: ChangeEvent) -> None:
        if event.topic not in self.topics or event in self._waiting:
            return
        if len(self._waiting) >= self._limit:
            logger.warning("events_listener_too_slow", extra={"waiting": len(self._waiting)})
            self.close()
            return
        self._waiting[event] = None
        self._arrived.set()

    async def next(self, timeout_seconds: float) -> ChangeEvent | None:
        if not self._waiting and not self._cut.is_set():
            self._arrived.clear()
            try:
                await asyncio.wait_for(self._arrived.wait(), timeout_seconds)
            except TimeoutError:
                return None
        if self._cut.is_set():
            raise EventsCutError
        event = next(iter(self._waiting))
        del self._waiting[event]
        return event

    async def wait_cut(self) -> None:
        await self._cut.wait()

    def close(self) -> None:
        self._listeners.discard(self)
        self._waiting.clear()
        self._cut.set()
        self._arrived.set()


class MemoryEvents:
    """Events inside one process. Several changes of the same thing within the gathering time are one event."""

    def __init__(self, gather_seconds: float = GATHER_SECONDS, subscriber_limit: int = SUBSCRIBER_LIMIT) -> None:
        self._gather_seconds = gather_seconds
        self._subscriber_limit = subscriber_limit
        self._listeners: set[MemorySubscription] = set()
        self._gathered: dict[ChangeEvent, None] = {}
        self._timer: asyncio.TimerHandle | None = None

    def start(self) -> None:
        return None

    def publish(self, topic: str, reference: str, group_id: UUID = NO_GROUP) -> None:
        try:
            event = ChangeEvent(topic, group_id, reference)
            if not defer_until_commit(("event", id(self), event), partial(self._committed, event)):
                self._gather(event)
        except Exception:
            logger.exception("event_not_published", extra={"topic": topic})

    async def _committed(self, event: ChangeEvent) -> None:
        self._gather(event)

    def _gather(self, event: ChangeEvent) -> None:
        self._gathered[event] = None
        if self._timer is None:
            loop = asyncio.get_running_loop()
            self._timer = loop.call_later(self._gather_seconds, self._flush, context=Context())

    def subscribe(self, topics: Collection[str]) -> MemorySubscription:
        subscription = MemorySubscription(topics, self._listeners, self._subscriber_limit)
        self._listeners.add(subscription)
        return subscription

    def cut(self) -> None:
        for listener in list(self._listeners):
            listener.close()

    def _flush(self) -> None:
        self._timer = None
        events, self._gathered = list(self._gathered), {}
        try:
            self._emit(events)
        except Exception:
            logger.exception("events_not_sent", extra={"events": len(events)})

    def _emit(self, events: list[ChangeEvent]) -> None:
        self._deliver(events)

    def _deliver(self, events: Iterable[ChangeEvent]) -> None:
        for event in events:
            for listener in list(self._listeners):
                listener.offer(event)

    def _flush_now(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._flush()

    async def aclose(self) -> None:
        self._flush_now()
        self.cut()
