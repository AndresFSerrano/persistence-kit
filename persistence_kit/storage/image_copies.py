from __future__ import annotations

import asyncio
import logging
from asyncio import AbstractEventLoop, Semaphore, Task
from dataclasses import dataclass
from weakref import WeakKeyDictionary

from persistence_kit.storage.errors import StorageNotFoundError
from persistence_kit.storage.images import (
    DEFAULT_MAX_DECODED_PIXELS,
    DEFAULT_MAX_PIXELS,
    DEFAULT_QUALITY,
    WEBP_CONTENT_TYPE,
    is_reducible,
    reduce_image,
)
from persistence_kit.storage.media import MediaStorage

logger = logging.getLogger(__name__)

DEFAULT_PATIENCE_SECONDS = 5.0


@dataclass(frozen=True, kw_only=True)
class ReductionLimits:
    quality: int = DEFAULT_QUALITY
    max_pixels: int = DEFAULT_MAX_PIXELS
    max_decoded_pixels: int = DEFAULT_MAX_DECODED_PIXELS
    patience_seconds: float = DEFAULT_PATIENCE_SECONDS


@dataclass(frozen=True, kw_only=True)
class ImageCopy:
    data: bytes | None = None
    settled: bool = True


JobKey = tuple[int, str]
NOT_REDUCIBLE = ImageCopy()
NOT_READY = ImageCopy(settled=False)
DEFAULT_LIMITS = ReductionLimits()

_turns: WeakKeyDictionary[AbstractEventLoop, Semaphore] = WeakKeyDictionary()
_jobs: WeakKeyDictionary[AbstractEventLoop, dict[JobKey, Task[ImageCopy]]] = WeakKeyDictionary()


async def read_image_copy(
    media: MediaStorage,
    key: str,
    width: int,
    *,
    limits: ReductionLimits = DEFAULT_LIMITS,
) -> ImageCopy:
    copy_key = media.copy_key(key, width)
    try:
        return ImageCopy(data=await media.read(copy_key))
    except StorageNotFoundError:
        pass
    except Exception:
        logger.exception("image_copy_not_read")
        return NOT_READY
    job = _shared_job(media, key, width, limits)
    done, _ = await asyncio.wait({job}, timeout=limits.patience_seconds)
    return job.result() if done else NOT_READY


def _shared_job(
    media: MediaStorage, key: str, width: int, limits: ReductionLimits
) -> Task[ImageCopy]:
    jobs = _jobs.setdefault(asyncio.get_running_loop(), {})
    job_key = (id(media.object_storage), media.copy_key(key, width))
    job = jobs.get(job_key)
    if job is None:
        job = asyncio.create_task(_finished_job(jobs, job_key, media, key, width, limits))
        jobs[job_key] = job
    return job


async def _finished_job(
    jobs: dict[JobKey, Task[ImageCopy]],
    job_key: JobKey,
    media: MediaStorage,
    key: str,
    width: int,
    limits: ReductionLimits,
) -> ImageCopy:
    try:
        return await _new_copy(media, key, width, limits)
    except StorageNotFoundError:
        return NOT_READY
    except Exception:
        logger.exception("image_copy_not_made")
        return NOT_READY
    finally:
        jobs.pop(job_key, None)


async def _new_copy(
    media: MediaStorage, key: str, width: int, limits: ReductionLimits
) -> ImageCopy:
    content_type = await media.content_type_of(key)
    if not is_reducible(content_type):
        return NOT_REDUCIBLE
    async with _turns.setdefault(asyncio.get_running_loop(), Semaphore(1)):
        original = await media.read(key)
        reduced = await asyncio.to_thread(
            reduce_image,
            original,
            content_type,
            width,
            quality=limits.quality,
            max_pixels=limits.max_pixels,
            max_decoded_pixels=limits.max_decoded_pixels,
        )
        del original
    if reduced is None:
        return NOT_REDUCIBLE
    await _keep_copy(media, key, width, reduced)
    return ImageCopy(data=reduced)


async def _keep_copy(media: MediaStorage, key: str, width: int, reduced: bytes) -> None:
    copy_key = media.copy_key(key, width)
    try:
        await media.upload(copy_key, reduced, content_type=WEBP_CONTENT_TYPE)
    except Exception:
        logger.exception("image_copy_not_kept")
        return
    try:
        await media.content_type_of(key)
    except StorageNotFoundError:
        await media.delete(copy_key)
