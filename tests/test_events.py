import asyncio
import json
from uuid import uuid4

import pytest
from queue_lab import only_postgres, open_lab
from sqlalchemy import text

from persistence_kit.events import (
    NO_GROUP,
    ChangeEvent,
    EventsCutError,
    EventStream,
    MemoryEvents,
    PostgresEvents,
    ServiceEventSource,
    build_service_events,
)
from persistence_kit.events.source import EVENTS_PATH, _http_client, read_events
from persistence_kit.events.stream import KEEP_ALIVE, READY, frame
from persistence_kit.repository import transaction
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine

KEY = "a-key-only-for-the-tests"
SHOP = uuid4()
http = _http_client()


async def _nothing() -> None:
    return None


async def _ignored(_event: ChangeEvent) -> None:
    return None


@pytest.mark.asyncio
async def test_what_changes_together_is_one_event():
    events = MemoryEvents(0.05)
    subscription = events.subscribe(("a",))
    for _ in range(5):
        events.publish("a", "one", SHOP)
    events.publish("a", "two", SHOP)
    events.publish("b", "one", SHOP)
    found = [await subscription.next(1), await subscription.next(1), await subscription.next(0.1)]
    assert found == [ChangeEvent("a", SHOP, "one"), ChangeEvent("a", SHOP, "two"), None]


@pytest.mark.asyncio
async def test_the_group_is_optional():
    events = MemoryEvents(0.001)
    subscription = events.subscribe(("a",))
    events.publish("a", "one")
    assert await subscription.next(1) == ChangeEvent("a", NO_GROUP, "one")


@pytest.mark.asyncio
async def test_inside_a_transaction_it_is_told_only_when_it_commits():
    events = MemoryEvents(0.001)
    subscription = events.subscribe(("a",))
    with pytest.raises(RuntimeError):
        async with transaction():
            events.publish("a", "undone", SHOP)
            raise RuntimeError
    async with transaction():
        events.publish("a", "saved", SHOP)
        before = await subscription.next(0.1)
    after = await subscription.next(1)
    assert (before, after) == (None, ChangeEvent("a", SHOP, "saved"))
    assert await subscription.next(0.1) is None


@pytest.mark.asyncio
async def test_what_a_task_tells_after_its_transaction_ended_is_not_kept_forever():
    events, ended = MemoryEvents(0.001), asyncio.Event()
    subscription = events.subscribe(("a",))

    async def late() -> None:
        await ended.wait()
        events.publish("a", "late", SHOP)

    async with transaction():
        task = asyncio.create_task(late())
    ended.set()
    await task
    assert (await subscription.next(1)).reference == "late"


@pytest.mark.asyncio
async def test_a_slow_listener_is_cut_and_the_others_do_not_notice():
    events, stuck = MemoryEvents(0.001, subscriber_limit=3), asyncio.Event()
    quick = events.subscribe(("a",))

    async def receive() -> dict:
        await stuck.wait()
        return {}

    async def send(message: dict) -> None:
        if message["type"] == "http.response.body":
            await stuck.wait()

    stream = asyncio.create_task(EventStream(events.subscribe(("a",)))({"type": "http"}, receive, send))
    heard = []
    for number in range(8):
        events.publish("a", str(number), SHOP)
        heard.append((await quick.next(1)).reference)
    await asyncio.wait_for(stream, 3)
    assert heard == [str(number) for number in range(8)]


@pytest.mark.asyncio
async def test_a_quiet_stream_keeps_alive_and_ends_when_it_is_cut():
    events, sent, stuck = MemoryEvents(), [], asyncio.Event()

    async def receive() -> dict:
        await stuck.wait()
        return {}

    async def send(message: dict) -> None:
        sent.append(message.get("body"))

    stream = asyncio.create_task(EventStream(events.subscribe(("a",)), 0.02)({"type": "http"}, receive, send))
    await asyncio.sleep(0.1)
    events.cut()
    await asyncio.wait_for(stream, 1)
    assert sent[1:3] == [READY, KEEP_ALIVE]
    assert sent[-1] == b""


@pytest.mark.asyncio
async def test_a_stream_closes_its_subscription_when_the_client_goes():
    events, gone = MemoryEvents(), asyncio.Event()

    async def receive() -> dict:
        await gone.wait()
        return {"type": "http.disconnect"}

    async def send(_message: dict) -> None:
        return None

    subscription = events.subscribe(("a",))
    stream = asyncio.create_task(EventStream(subscription)({"type": "http"}, receive, send))
    await asyncio.sleep(0.02)
    gone.set()
    await asyncio.wait_for(stream, 1)
    with pytest.raises(EventsCutError):
        await subscription.next(0.1)


@pytest.mark.asyncio
async def test_publishing_never_breaks_what_was_being_done(monkeypatch):
    events = MemoryEvents(0.001)

    def broken(_events) -> None:
        raise RuntimeError

    monkeypatch.setattr(events, "_emit", broken)
    events.publish("a", "one")
    await asyncio.sleep(0.02)
    monkeypatch.undo()
    subscription = events.subscribe(("a",))
    events.publish("a", "two")
    assert (await subscription.next(1)).reference == "two"


@pytest.mark.parametrize("group_field", ["group_id", "business_id"])
def test_the_frame_is_what_the_others_read(group_field):
    lines = frame(ChangeEvent("conversation", SHOP, "x"), group_field).decode().split("\n")
    assert lines[0] == "event: conversation" and lines[2:] == ["", ""]
    assert json.loads(lines[1].removeprefix("data: ")) == {group_field: str(SHOP), "reference": "x"}


@pytest.mark.asyncio
async def test_the_reader_joins_the_lines_of_an_event_and_skips_the_comments():
    async def lines():
        for line in (": alive", "", "event: a", "data: one", "data:two", "", "data: without a name", "", "event: b"):
            yield line

    assert [found async for found in read_events(lines())] == [("a", "one\ntwo")]


@pytest.mark.asyncio
async def test_another_service_is_heard_with_its_key():
    asked, heard = [], []

    def answer(request: http.Request) -> http.Response:
        asked.append((request.url.path, request.headers["x-service-key"], request.headers["accept"]))
        told = [ChangeEvent("a", SHOP, "one"), ChangeEvent("other", SHOP, "no"), ChangeEvent("a", SHOP, "two")]
        broken = b"event: a\ndata: broken\n\nevent: a\ndata: {}\n\nevent: a\ndata: [1]\n\n"
        return http.Response(200, content=READY + KEEP_ALIVE + broken + b"".join(map(frame, told)))

    async def ready() -> None:
        heard.append("ready")

    async def take(event: ChangeEvent) -> None:
        heard.append(event)

    source = build_service_events(
        "http://shop.local/", ("a",), take, ready, {"X-Service-Key": KEY}, transport=http.MockTransport(answer)
    )
    await source.hear()
    await source.aclose()

    assert asked == [(EVENTS_PATH, KEY, "text/event-stream")]
    assert heard == ["ready", ChangeEvent("a", SHOP, "one"), ChangeEvent("a", SHOP, "two")]


async def _pauses(answer, on_event=_ignored, on_ready=_nothing, times: int = 4) -> list[float]:
    pauses = []

    async def sleep(seconds: float) -> None:
        pauses.append(seconds)
        if len(pauses) == times:
            raise asyncio.CancelledError

    client = http.AsyncClient(base_url="http://shop.local", transport=http.MockTransport(answer))
    source = ServiceEventSource(client, ("a",), on_event, on_ready, sleep=sleep)
    with pytest.raises(asyncio.CancelledError):
        await source.keep_hearing()
    await source.aclose()
    return pauses


@pytest.mark.asyncio
async def test_a_service_that_is_down_is_tried_again_with_longer_pauses():
    def answer(_request: http.Request) -> http.Response:
        return http.Response(503)

    pauses = await _pauses(answer)
    assert 0.5 <= pauses[0] <= 1.0 and 4.0 <= pauses[3] <= 8.0


@pytest.mark.asyncio
async def test_every_connection_says_it_is_ready_and_a_handler_that_fails_connects_again():
    seen = []

    def answer(_request: http.Request) -> http.Response:
        return http.Response(200, content=READY + frame(ChangeEvent("a", SHOP, "one")))

    async def ready() -> None:
        seen.append("ready")

    async def fails_once(event: ChangeEvent) -> None:
        if seen == ["ready"]:
            raise RuntimeError
        seen.append(event.reference)

    pauses = await _pauses(answer, fails_once, ready, times=2)
    assert seen == ["ready", "ready", "one"]
    assert max(pauses) <= 1.0


@only_postgres
@pytest.mark.asyncio
async def test_another_process_hears_it_and_a_lost_connection_comes_back(tmp_path, monkeypatch):
    async with open_lab("postgres", tmp_path, monkeypatch, name="events"):
        said, heard = PostgresEvents(gather_seconds=0.01), PostgresEvents(gather_seconds=0.01)
        apart = PostgresEvents("another_channel", 0.01)
        for events in (heard, apart):
            events.start()
            await asyncio.wait_for(events.listening.wait(), 10)
        first, other = heard.subscribe(("a",)), apart.subscribe(("a",))
        async with transaction():
            said.publish("a", "one", SHOP)
        one = await first.next(5)
        async with get_engine().begin() as connection:
            await connection.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE query LIKE 'LISTEN%service_events%' AND datname = current_database()"
                )
            )
        with pytest.raises(EventsCutError):
            await first.next(10)
        await asyncio.sleep(0.1)
        await asyncio.wait_for(heard.listening.wait(), 15)
        second = heard.subscribe(("a",))
        said.publish("a", "two", SHOP)
        two = await second.next(5)
        silence = await other.next(0.1)
        for events in (said, heard, apart):
            await events.aclose()

    assert (one, two, silence) == (ChangeEvent("a", SHOP, "one"), ChangeEvent("a", SHOP, "two"), None)
