import asyncio
import logging
from collections.abc import Collection
from dataclasses import asdict

from persistence_kit.work_queue.contracts import TopicState, WorkQueue

logger = logging.getLogger(__name__)


async def queue_state(queue: WorkQueue, topics: Collection[str]) -> list[TopicState]:
    return [await queue.state(topic) for topic in topics]


async def watch_queue(queue: WorkQueue, topics: Collection[str], seconds: float = 60.0) -> None:
    """Writes how the queue is every so often, for the alarms and for whoever decides how many workers there are."""
    while True:
        try:
            for found in await queue_state(queue, topics):
                logger.info("queue_state", extra=asdict(found))
        except Exception:
            logger.exception("queue_state_unknown")
        await asyncio.sleep(seconds)
