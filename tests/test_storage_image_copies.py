import asyncio
import threading
import time

import pytest

from persistence_kit.api.exceptions import NotFoundException
from persistence_kit.storage import (
    LocalObjectStorage,
    MediaStorage,
    ReductionLimits,
    StorageError,
    StorageNotFoundError,
    StorageUploadError,
    image_copies,
    read_image_copy,
    serve_image_copy,
)
from image_samples import clear_png, opened

KEY = "owner/avatar.png"
COPY = "owner/avatar.png.widths/320.webp"
FOREVER = "public, max-age=31536000, immutable"
SVG = b'<svg xmlns="http://www.w3.org/2000/svg"/>'


class WatchedStorage(LocalObjectStorage):
    def __init__(self, base_dir) -> None:
        super().__init__(base_dir=str(base_dir), public_base_url="", signing_secret="test-secret")
        self.uploads: list[str] = []
        self.failing_reads: set[str] = set()
        self.failing_uploads = False

    async def read(self, key):
        if key in self.failing_reads:
            raise StorageError("down")
        return await super().read(key)

    async def upload(self, key, data, content_type="application/octet-stream"):
        if self.failing_uploads:
            raise StorageUploadError("full")
        self.uploads.append(key)
        return await super().upload(key, data, content_type)


@pytest.fixture
def storage(tmp_path):
    return WatchedStorage(tmp_path)


def media_of(storage) -> MediaStorage:
    return MediaStorage(storage=storage, public_base_url=None, url_prefix="/media")


@pytest.fixture
def media(storage):
    return media_of(storage)


async def served(media, key=KEY, width=320, **options):
    return await serve_image_copy(media, key, width, cache_control=FOREVER, **options)


@pytest.mark.asyncio
async def test_the_copy_is_made_once_kept_beside_the_original_and_then_only_served(media, storage):
    data = clear_png()
    await media.upload(KEY, data, "image/png")

    first = await served(media)
    second = await served(media)

    assert first.body == second.body
    assert opened(first.body).size == (320, 160)
    assert first.headers["content-type"] == "image/webp"
    assert first.headers["cache-control"] == FOREVER
    assert first.headers["x-content-type-options"] == "nosniff"
    assert storage.uploads == [KEY, COPY]
    assert await media.read(KEY) == data
    assert await media.content_type_of(COPY) == "image/webp"


@pytest.mark.asyncio
async def test_requests_at_the_same_time_share_the_work_and_one_image_is_reduced_at_a_time(
    media, storage, monkeypatch
):
    for name in ("a", "b", "c"):
        await media.upload(f"owner/{name}.png", clear_png(), "image/png")
    storage.uploads.clear()
    real = image_copies.reduce_image
    working: list[int] = []
    most: list[int] = []
    threads: set[int] = set()

    def watched(*args, **kwargs):
        working.append(1)
        most.append(len(working))
        threads.add(threading.get_ident())
        time.sleep(0.03)
        try:
            return real(*args, **kwargs)
        finally:
            working.pop()

    monkeypatch.setattr(image_copies, "reduce_image", watched)

    answers = await asyncio.gather(
        *(
            read_image_copy(media_of(storage), f"owner/{name}.png", 320)
            for name in ("a", "b", "c")
            for _ in range(5)
        )
    )

    assert all(answer.data for answer in answers)
    assert sorted(storage.uploads) == [f"owner/{name}.png.widths/320.webp" for name in ("a", "b", "c")]
    assert (len(most), max(most)) == (3, 1)
    assert threading.get_ident() not in threads


@pytest.mark.asyncio
async def test_whoever_waits_too_long_gets_the_original_and_the_copy_is_still_made(
    media, monkeypatch
):
    data = clear_png()
    await media.upload(KEY, data, "image/png")
    real = image_copies.reduce_image

    def slow(*args, **kwargs):
        time.sleep(0.2)
        return real(*args, **kwargs)

    monkeypatch.setattr(image_copies, "reduce_image", slow)

    early = await read_image_copy(media, KEY, 320, limits=ReductionLimits(patience_seconds=0.01))
    later = await read_image_copy(media, KEY, 320)

    assert (early.data, early.settled) == (None, False)
    assert opened(later.data).size == (320, 160)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("data", "content_type"), [(SVG, "image/svg+xml"), (b"broken", "image/png")]
)
async def test_what_cannot_be_reduced_goes_out_as_it_was_kept(media, storage, data, content_type):
    await media.upload(KEY, data, content_type)

    answer = await served(media)

    assert answer.headers["content-type"].startswith(content_type)
    assert answer.headers["cache-control"] == FOREVER
    assert storage.uploads == [KEY]


@pytest.mark.asyncio
async def test_a_failure_while_reducing_serves_the_original_for_a_short_while(media, monkeypatch):
    await media.upload(KEY, clear_png(), "image/png")

    def broken(*args, **kwargs):
        raise MemoryError

    monkeypatch.setattr(image_copies, "reduce_image", broken)

    answer = await served(media)

    assert answer.headers["content-type"] == "image/png"
    assert answer.headers["cache-control"] == "public, max-age=60"


@pytest.mark.asyncio
async def test_a_copy_that_cannot_be_read_or_kept_never_breaks_the_answer(media, storage):
    await media.upload(KEY, clear_png(), "image/png")
    storage.failing_uploads = True
    unkept = await served(media)
    storage.failing_reads.add(COPY)
    unread = await served(media)

    assert unkept.headers["content-type"] == "image/webp"
    assert unread.headers["content-type"] == "image/png"
    assert unread.headers["cache-control"] == "public, max-age=60"


@pytest.mark.asyncio
async def test_an_image_that_does_not_exist_is_not_found(media):
    with pytest.raises(NotFoundException):
        await served(media)


@pytest.mark.asyncio
async def test_the_copies_go_away_with_the_original_and_the_neighbours_stay(media, storage):
    neighbour = "owner/avatar.png2"
    for key in (KEY, neighbour):
        await media.upload(key, clear_png(), "image/png")
        await served(media, key)
        await served(media, key, 640)

    await media.delete_with_copies(KEY)

    assert sorted(await storage.list_keys()) == [
        neighbour,
        f"{neighbour}.widths/320.webp",
        f"{neighbour}.widths/640.webp",
    ]
    with pytest.raises(NotFoundException):
        await served(media)


@pytest.mark.asyncio
async def test_an_original_deleted_while_it_is_reduced_leaves_no_copy(media, storage, monkeypatch):
    await media.upload(KEY, clear_png(), "image/png")
    real = image_copies.reduce_image

    def deleted_meanwhile(*args, **kwargs):
        asyncio.run(media.delete_with_copies(KEY))
        return real(*args, **kwargs)

    monkeypatch.setattr(image_copies, "reduce_image", deleted_meanwhile)

    await read_image_copy(media, KEY, 320)

    assert await storage.list_keys() == []


@pytest.mark.asyncio
async def test_a_local_file_is_never_seen_half_written(storage):
    versions = [bytes([number]) * 3_000_000 for number in (1, 2)]
    await storage.upload("a.bin", versions[0])
    seen: set[tuple[int, int]] = set()

    async def write():
        for turn in range(20):
            await storage.upload("a.bin", versions[turn % 2])

    writer = asyncio.create_task(write())
    while not writer.done():
        data = await storage.read("a.bin")
        seen.add((len(data), len(set(data[:: len(data) // 100 or 1]))))
    await writer

    assert await storage.list_keys() == ["a.bin"]
    assert not list(storage._base_dir.rglob("*.partial"))
    if storage._base_dir.drive == "":
        assert seen == {(3_000_000, 1)}


@pytest.mark.asyncio
async def test_a_local_file_open_by_someone_else_is_still_replaced(storage, monkeypatch):
    def refused(self, target):
        raise PermissionError

    monkeypatch.setattr("pathlib.Path.replace", refused)

    await storage.upload("a.bin", b"new")

    assert await storage.read("a.bin") == b"new"
    with pytest.raises(StorageNotFoundError):
        await storage.read("b.bin")
