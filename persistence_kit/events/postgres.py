import asyncio
import json
import logging
from contextvars import Context
from typing import Any
from uuid import UUID

from sqlalchemy import func, select

from persistence_kit.events.contracts import ChangeEvent
from persistence_kit.events.memory import GATHER_SECONDS, SUBSCRIBER_LIMIT, MemoryEvents
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine

CHANNEL = "service_events"
CHECK_SECONDS = 15.0
ANSWER_SECONDS = 5.0
FIRST_RETRY_SECONDS = 0.5
LAST_RETRY_SECONDS = 15.0

logger = logging.getLogger(__name__)


def written(event: ChangeEvent) -> str:
    return json.dumps([event.topic, str(event.group_id), event.reference])


def read(payload: str) -> ChangeEvent:
    topic, group_id, reference = json.loads(payload)
    return ChangeEvent(topic, UUID(group_id), reference)


class PostgresEvents(MemoryEvents):
    """Events between processes with LISTEN and NOTIFY, over the Postgres engine of the kit.

    What is said while the connection is down is lost, so when it ends and when it is back every listener is cut:
    it subscribes again and reads everything again.
    """

    def __init__(
        self,
        channel: str = CHANNEL,
        gather_seconds: float = GATHER_SECONDS,
        subscriber_limit: int = SUBSCRIBER_LIMIT,
    ) -> None:
        super().__init__(gather_seconds, subscriber_limit)
        self._channel = channel
        self._listener: asyncio.Task[None] | None = None
        self._sending: set[asyncio.Task[None]] = set()
        self._retry_seconds = FIRST_RETRY_SECONDS
        self.listening = asyncio.Event()

    def start(self) -> None:
        if self._listener is None:
            self._listener = asyncio.create_task(self._keep_listening(), context=Context())

    def _emit(self, events: list[ChangeEvent]) -> None:
        task = asyncio.create_task(self._notify(events), context=Context())
        self._sending.add(task)
        task.add_done_callback(self._sending.discard)

    async def _notify(self, events: list[ChangeEvent]) -> None:
        try:
            async with get_engine().begin() as connection:
                for event in events:
                    await connection.execute(select(func.pg_notify(self._channel, written(event))))
        except Exception as error:
            logger.warning("events_not_notified", extra={"events": len(events), "error": type(error).__name__})
            self._deliver(events)

    def _heard(self, _connection: Any, _process: int, _channel: str, payload: str) -> None:
        try:
            self._deliver([read(payload)])
        except Exception:
            logger.exception("event_not_read")

    async def _keep_listening(self) -> None:
        while True:
            try:
                await self._listen()
            except Exception as error:
                logger.warning("events_connection_lost", extra={"error": type(error).__name__})
            self.listening.clear()
            self.cut()
            await asyncio.sleep(self._retry_seconds)
            self._retry_seconds = min(self._retry_seconds * 2, LAST_RETRY_SECONDS)

    async def _listen(self) -> None:
        async with get_engine().connect() as connection:
            driver = (await connection.get_raw_connection()).driver_connection
            ended = asyncio.Event()

            def end(_connection: Any) -> None:
                ended.set()

            try:
                driver.add_termination_listener(end)
                await driver.add_listener(self._channel, self._heard)
                self.cut()
                self.listening.set()
                self._retry_seconds = FIRST_RETRY_SECONDS
                while not ended.is_set():
                    try:
                        await asyncio.wait_for(ended.wait(), CHECK_SECONDS)
                    except TimeoutError:
                        await driver.fetchval("SELECT 1", timeout=ANSWER_SECONDS)
            finally:
                await connection.invalidate()

    async def aclose(self) -> None:
        self._flush_now()
        if self._sending:
            await asyncio.wait(set(self._sending), timeout=ANSWER_SECONDS)
        if self._listener is not None:
            self._listener.cancel()
            await asyncio.gather(self._listener, return_exceptions=True)
            self._listener = None
        self.listening.clear()
        self.cut()
