import asyncio
import json
import logging
import random
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping
from importlib import import_module
from typing import Any
from uuid import UUID

from persistence_kit.events.contracts import ChangeEvent
from persistence_kit.events.errors import EventsCutError

EVENTS_PATH = "/internal/v1/events"
GROUP_FIELD = "group_id"
READY = "ready"
CONNECT_SECONDS = 5.0
SILENCE_SECONDS = 45.0
FIRST_PAUSE_SECONDS = 1.0
LONGEST_PAUSE_SECONDS = 30.0
HTTP_CLIENTS = ("httpx2", "httpx")

EventHandler = Callable[[ChangeEvent], Awaitable[None]]
ReadyHandler = Callable[[], Awaitable[None]]

logger = logging.getLogger(__name__)


async def read_events(lines: AsyncIterator[str]) -> AsyncIterator[tuple[str, str]]:
    """The name and the data of each event of a ``text/event-stream``, line by line."""
    name, data = "", []
    async for line in lines:
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if not line:
            if name:
                yield name, "\n".join(data)
            name, data = "", []
        elif field == "event":
            name = value
        elif field == "data":
            data.append(value)


class ServiceEventSource:
    """Hears the changes of another service over one connection, and connects again by itself when it is lost.

    ``on_ready`` runs on every connection, the first one included: what happened in between was not heard, so it
    reads everything again. A handler that raises also ends the connection, so its event is not lost in silence.
    """

    def __init__(
        self,
        client: Any,
        topics: Collection[str],
        on_event: EventHandler,
        on_ready: ReadyHandler,
        path: str = EVENTS_PATH,
        group_field: str = GROUP_FIELD,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    ) -> None:
        self._client = client
        self._topics = frozenset(topics)
        self._on_event = on_event
        self._on_ready = on_ready
        self._path = path
        self._group_field = group_field
        self._sleep = sleep
        self._pause = FIRST_PAUSE_SECONDS
        self._hearing: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._hearing is None:
            self._hearing = asyncio.create_task(self.keep_hearing(), name="service-events")

    async def aclose(self) -> None:
        if self._hearing is not None:
            self._hearing.cancel()
            await asyncio.gather(self._hearing, return_exceptions=True)
            self._hearing = None
        await self._client.aclose()

    async def keep_hearing(self) -> None:
        while True:
            try:
                await self.hear()
            except Exception as error:
                logger.warning("service_events_lost", extra={"error": type(error).__name__})
            await self._sleep(self._pause * random.uniform(0.5, 1.0))
            self._pause = min(self._pause * 2, LONGEST_PAUSE_SECONDS)

    async def hear(self) -> None:
        async with self._client.stream("GET", self._path) as response:
            response.raise_for_status()
            async for name, data in read_events(response.aiter_lines()):
                await self._take(name, data)

    async def _take(self, name: str, data: str) -> None:
        if name == READY:
            await self._handled(self._on_ready())
            self._pause = FIRST_PAUSE_SECONDS
        elif name in self._topics:
            event = self._read(name, data)
            if event is not None:
                await self._handled(self._on_event(event))

    def _read(self, name: str, data: str) -> ChangeEvent | None:
        try:
            told = json.loads(data)
            return ChangeEvent(name, UUID(told[self._group_field]), str(told["reference"]))
        except (ValueError, KeyError, TypeError, AttributeError):
            logger.warning("service_event_unreadable", extra={"topic": name})
            return None

    async def _handled(self, handling: Awaitable[None]) -> None:
        try:
            await handling
        except Exception as error:
            logger.exception("service_event_not_handled")
            raise EventsCutError from error


def _http_client() -> Any:
    for name in HTTP_CLIENTS:
        try:
            return import_module(name)
        except ModuleNotFoundError:
            continue
    raise ModuleNotFoundError(
        "build_service_events requires the optional capability 'restclient'. "
        "Install it with: pip install 'persistence-kit[restclient]'"
    )


def build_service_events(
    base_url: str,
    topics: Collection[str],
    on_event: EventHandler,
    on_ready: ReadyHandler,
    headers: Mapping[str, str] | None = None,
    path: str = EVENTS_PATH,
    group_field: str = GROUP_FIELD,
    transport: Any = None,
) -> ServiceEventSource:
    """A source over its own HTTP client; ``headers`` carries the key the other service asks for."""
    http = _http_client()
    client = http.AsyncClient(
        base_url=base_url.rstrip("/"),
        transport=transport,
        timeout=http.Timeout(SILENCE_SECONDS, connect=CONNECT_SECONDS),
        headers={**(headers or {}), "Accept": "text/event-stream"},
    )
    return ServiceEventSource(client, topics, on_event, on_ready, path, group_field)
