import asyncio
import logging
import time
from collections import Counter, deque
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from functools import partial
from typing import TypeVar
from uuid import UUID, uuid4

from persistence_kit.events.contracts import Events
from persistence_kit.events.errors import EventsCutError
from persistence_kit.work_queue.contracts import JobDone, JobHandler, TakenJob, WorkerRules, WorkQueue
from persistence_kit.work_queue.errors import JobBusyError, JobLostError, JobPostponedError, JobRefusedError
from persistence_kit.work_queue.slot_control import GROW_SECONDS, SlotControl

QUEUE_EVENT = "queue"
TAKE_AT_ONCE = 10
BEAT_SECONDS = 5.0
MINUTE = 60.0
PURGE_SECONDS = 3600.0
RESUBSCRIBE_SECONDS = 1.0
LISTEN_SECONDS = 60.0
SETTLE_WAITS = (0.5, 2.0, 5.0)

logger = logging.getLogger(__name__)
T = TypeVar("T")


def ring(events: Events) -> None:
    """Tells the workers of every process that a job arrived."""
    events.publish(QUEUE_EVENT, "")


@dataclass(slots=True)
class _Running:
    job: TakenJob
    task: asyncio.Task[None] | None = None
    settling: bool = False


@dataclass(slots=True)
class _Line:
    topic: str
    handler: JobHandler
    control: SlotControl
    running: dict[UUID, _Running] = field(default_factory=dict)
    tasks: set[asyncio.Task[None]] = field(default_factory=set)
    served: deque[float] = field(default_factory=deque)
    more: bool = False

    def by_group(self) -> Counter[UUID]:
        return Counter(found.job.group_id for found in self.running.values())


class QueueWorker:
    """Attends the jobs of its topics. Several can run at once, in one machine or in many, over the same queue."""

    def __init__(
        self,
        queue: WorkQueue,
        handlers: Mapping[str, JobHandler],
        rules: WorkerRules | None = None,
        events: Events | None = None,
        timer: Callable[[], float] = time.monotonic,
    ) -> None:
        self._queue = queue
        self._rules = rules or WorkerRules()
        self._events = events
        self._timer = timer
        self._name = uuid4().hex
        self._signal = asyncio.Event()
        self._stopping = False
        self._loops: list[asyncio.Task[None]] = []
        self._lines = [
            _Line(topic, handler, SlotControl(self._rules.min_slots, self._rules.max_slots, self._rules.slow_seconds))
            for topic, handler in handlers.items()
        ]

    def wake(self) -> None:
        self._signal.set()

    @property
    def busy(self) -> bool:
        return any(line.tasks for line in self._lines)

    def slots(self, topic: str) -> int:
        return next(line.control.slots for line in self._lines if line.topic == topic)

    def start(self) -> None:
        loops = [
            self._feed(),
            self._repeat(self._keep, self._queue.held_seconds / 3),
            self._repeat(self._beat, BEAT_SECONDS),
            self._repeat(self._queue.purge, PURGE_SECONDS),
        ]
        if self._events is not None:
            loops.append(self._listen(self._events))
        self._queue.add_listener(self.wake)
        self._loops = [asyncio.create_task(loop) for loop in loops]

    async def stop(self) -> None:
        """Takes nothing else, waits for what runs and gives back what does not end in time."""
        self._stopping = True
        self._queue.remove_listener(self.wake)
        self.wake()
        if self._loops:
            await asyncio.gather(self._loops[0], return_exceptions=True)
        tasks = [task for line in self._lines for task in line.tasks]
        if tasks:
            _, late = await asyncio.wait(tasks, timeout=self._rules.stop_seconds)
            for task in late:
                task.cancel()
            await asyncio.gather(*late, return_exceptions=True)
            logger.info("queue_worker_stopped", extra={"finished": len(tasks) - len(late), "released": len(late)})
        for loop in self._loops:
            loop.cancel()
        await asyncio.gather(*self._loops, return_exceptions=True)
        for line in self._lines:
            with suppress(Exception):
                await self._queue.leave(line.topic, self._name)

    async def _repeat(self, act: Callable[[], Awaitable[None]], seconds: float) -> None:
        while True:
            try:
                await act()
            except Exception:
                logger.exception("queue_round_crashed")
            await asyncio.sleep(seconds)

    async def _listen(self, events: Events) -> None:
        while True:
            subscription = events.subscribe((QUEUE_EVENT,))
            try:
                while True:
                    if await subscription.next(LISTEN_SECONDS) is not None:
                        self.wake()
            except EventsCutError:
                await asyncio.sleep(RESUBSCRIBE_SECONDS)
                self.wake()
            finally:
                subscription.close()

    async def _feed(self) -> None:
        while not self._stopping:
            self._signal.clear()
            going = False
            for line in self._lines:
                try:
                    going = await self._fill(line) or going
                except Exception:
                    logger.exception("queue_take_crashed", extra={"topic": line.topic})
            if going:
                continue
            growing = any(line.more and line.control.can_grow for line in self._lines)
            with suppress(TimeoutError):
                await asyncio.wait_for(self._signal.wait(), GROW_SECONDS if growing else self._rules.round_seconds)

    async def _fill(self, line: _Line) -> bool:
        if line.more:
            line.control.press(self._timer())
        free = max(0, line.control.slots - len(line.tasks))
        share = max(1, int(line.control.slots * self._rules.group_share))
        taking = await self._queue.take(line.topic, min(free, TAKE_AT_ONCE), line.by_group(), share)
        line.more = taking.more
        for job in taking.jobs:
            found = line.running[job.id] = _Running(job)
            found.task = asyncio.create_task(self._run(line, found))
            line.tasks.add(found.task)
            found.task.add_done_callback(line.tasks.discard)
        return bool(taking.jobs) and taking.more

    async def _run(self, line: _Line, found: _Running) -> None:
        job, done = found.job, None
        try:
            done = await self._attend(line, found)
        except asyncio.CancelledError:
            if job.id in line.running:
                await self._give_back(job)
            raise
        except Exception:
            logger.exception("queue_job_not_settled", extra={"topic": job.topic, "job_id": str(job.id)})
        finally:
            line.running.pop(job.id, None)
            self.wake()
        if done is not None and done.after is not None:
            try:
                await done.after()
            except Exception:
                logger.exception("queue_after_crashed", extra={"topic": job.topic})

    async def _settle(self, job: TakenJob, act: Callable[[], Awaitable[T]]) -> T:
        """Tells the queue how a job ended; if the database blinks it insists, so the job is not attended again."""
        for wait in SETTLE_WAITS:
            try:
                return await act()
            except Exception as error:
                extra = {"topic": job.topic, "job_id": str(job.id), "error": type(error).__name__}
                logger.warning("queue_job_settled_late", extra=extra)
                await asyncio.sleep(wait)
        return await act()

    async def _give_back(self, job: TakenJob) -> None:
        try:
            await self._queue.release(job)
        except Exception:
            logger.exception("queue_job_not_released", extra={"topic": job.topic, "job_id": str(job.id)})

    async def _attend(self, line: _Line, found: _Running) -> JobDone | None:
        job, started = found.job, self._timer()
        try:
            done = await line.handler(job)
        except JobLostError:
            logger.warning("queue_job_lost", extra={"topic": job.topic, "job_id": str(job.id)})
            return None
        except JobRefusedError as error:
            await self._failed(found, error, again=False)
            return None
        except JobBusyError as error:
            line.control.strain(self._timer())
            await self._failed(found, error, counted=not isinstance(error, JobPostponedError))
            return None
        except Exception as error:
            logger.exception("queue_job_crashed", extra={"topic": job.topic, "job_id": str(job.id)})
            await self._failed(found, error)
            return None
        found.settling = True
        await self._settle(job, partial(self._queue.finish, job))
        now = self._timer()
        line.served.append(now)
        line.control.measure(now - started, now)
        if done is not None and done.strained:
            line.control.strain(now)
        return done

    async def _failed(self, found: _Running, error: Exception, again: bool = True, counted: bool = True) -> None:
        found.settling, job = True, found.job
        reason = type(error.__cause__ or error).__name__
        wait = await self._settle(job, partial(self._queue.fail, job, reason, again, counted))
        if wait is None:
            return
        asyncio.get_running_loop().call_later(wait, self.wake)
        extra = {"topic": job.topic, "job_id": str(job.id), "attempt": job.attempt, "error": reason}
        logger.warning("queue_job_waits", extra={**extra, "wait_seconds": round(wait, 1)})

    async def _keep(self) -> None:
        for line in self._lines:
            for found in list(line.running.values()):
                job = found.job
                try:
                    kept = found.settling or await self._queue.extend(job)
                except Exception:
                    logger.exception("queue_job_not_extended", extra={"topic": job.topic, "job_id": str(job.id)})
                    continue
                if not kept and not found.settling and line.running.pop(job.id, None) is not None:
                    logger.warning("queue_job_lost", extra={"topic": job.topic, "job_id": str(job.id)})
                    found.task.cancel()

    async def _beat(self) -> None:
        now = self._timer()
        for line in self._lines:
            while line.served and line.served[0] < now - MINUTE:
                line.served.popleft()
            if not line.tasks:
                line.control.rest(now)
            await self._queue.beat(line.topic, self._name, line.control.slots, len(line.served))
