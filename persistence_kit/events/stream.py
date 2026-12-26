import asyncio
import json
from contextlib import suppress

from starlette.responses import Response
from starlette.types import Receive, Scope, Send

from persistence_kit.events.contracts import ChangeEvent, EventSubscription
from persistence_kit.events.errors import EventsCutError

EVENT_STREAM = "text/event-stream"
READY = b"event: ready\ndata: {}\n\n"
KEEP_ALIVE = b": keep-alive\n\n"
KEEP_ALIVE_SECONDS = 15.0
GOODBYE_SECONDS = 1.0
DISCONNECT = "http.disconnect"
GROUP_FIELD = "group_id"


def frame(event: ChangeEvent, group_field: str = GROUP_FIELD) -> bytes:
    data = {group_field: str(event.group_id), "reference": event.reference}
    return f"event: {event.topic}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n".encode()


class EventStream(Response):
    """The events of a subscription as they happen. It ends when either side goes or the subscription is cut."""

    def __init__(
        self,
        subscription: EventSubscription,
        keep_alive_seconds: float = KEEP_ALIVE_SECONDS,
        group_field: str = GROUP_FIELD,
    ) -> None:
        super().__init__(
            headers={"content-type": EVENT_STREAM, "cache-control": "no-cache", "x-accel-buffering": "no"}
        )
        del self.headers["content-length"]
        self._subscription = subscription
        self._keep_alive_seconds = keep_alive_seconds
        self._group_field = group_field

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        subscription = self._subscription
        try:
            await send({"type": "http.response.start", "status": self.status_code, "headers": self.raw_headers})
            ends = [self._write(send), self._gone(receive), subscription.wait_cut()]
            tasks = [asyncio.create_task(end) for end in ends]
            try:
                await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            with suppress(TimeoutError, OSError):
                await asyncio.wait_for(send({"type": "http.response.body", "body": b""}), GOODBYE_SECONDS)
        finally:
            subscription.close()

    async def _write(self, send: Send) -> None:
        await self._chunk(send, READY)
        with suppress(EventsCutError):
            while True:
                event = await self._subscription.next(self._keep_alive_seconds)
                await self._chunk(send, frame(event, self._group_field) if event is not None else KEEP_ALIVE)

    async def _chunk(self, send: Send, body: bytes) -> None:
        await send({"type": "http.response.body", "body": body, "more_body": True})

    async def _gone(self, receive: Receive) -> None:
        while (await receive())["type"] != DISCONNECT:
            pass
