from __future__ import annotations

import logging
import random
from collections import Counter, defaultdict, deque
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import aclosing
from datetime import datetime, timedelta, timezone
from heapq import heapify, heappop, heappush
from typing import Any
from uuid import UUID

from persistence_kit.contracts.repository import Repository
from persistence_kit.events.contracts import NO_GROUP
from persistence_kit.repository.transaction import after_commit, transaction
from persistence_kit.utils.identifiers import ordered_id
from persistence_kit.work_queue.claims import WorkClaims
from persistence_kit.work_queue.contracts import QueueRules, TakenJob, Taking, TopicState
from persistence_kit.work_queue.entities import JobStatus, QueueBeat, QueueJob
from persistence_kit.work_queue.errors import JobLostError
from persistence_kit.work_queue.rows import JobRows, Sealer, delete_in_batches, named_id, utc_now

JOB_PURPOSE = "queue-job"
KEY_PURPOSE = "queue-key"
BEAT_PURPOSE = "queue-beat"
TOP_PRIORITY = 99
FRONT_SIZE = 20
HELD_LIMIT = 1000
BEAT_SECONDS = 30
REST_SECONDS = 0.5
HOUR_SECONDS = 3600
DAY_SECONDS = 86400
OPEN = [JobStatus.WAITING.value, JobStatus.TAKEN.value]
INTERRUPTED = "Interrupted"

logger = logging.getLogger(__name__)


def _written(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat()


class RepositoryWorkQueue:
    """A queue over a table: jobs of one key run one at a time and in order, whoever takes them.

    A key is held with a lease that expires, so the work of a process that dies goes to another. Every write of a
    taken job checks the lease and the number of the attempt first: a worker that lost it changes nothing.
    """

    def __init__(
        self,
        jobs: JobRows,
        beats: Repository[QueueBeat, UUID],
        claims: WorkClaims,
        rules: QueueRules | None = None,
        sealer: Sealer | None = None,
        now: Callable[[], datetime] = utc_now,
    ) -> None:
        self._jobs = jobs
        self._beats = beats
        self._claims = claims
        self._sealer = sealer
        self.rules = rules or QueueRules()
        self._now = now
        self._listeners: list[Callable[[], None]] = []
        self._resting: dict[UUID, tuple[str, UUID]] = {}
        self._served_at: dict[UUID, str] = {}

    @property
    def held_seconds(self) -> float:
        return self.rules.held_seconds

    def add_listener(self, act: Callable[[], None]) -> None:
        self._listeners.append(act)

    def remove_listener(self, act: Callable[[], None]) -> None:
        if act in self._listeners:
            self._listeners.remove(act)

    def _stamp(self, seconds: float = 0) -> str:
        return _written(self._now() + timedelta(seconds=seconds))

    async def put(
        self,
        topic: str,
        key: str,
        payload: str,
        *,
        dedup_id: str | None = None,
        group_id: UUID = NO_GROUP,
        priority: int = 0,
        run_after: datetime | None = None,
    ) -> bool:
        arrival, now = ordered_id().hex, self._stamp()
        job = QueueJob(
            topic=topic,
            key_id=named_id(self._sealer, KEY_PURPOSE, f"{topic}:{key}"),
            group_id=group_id,
            payload=payload,
            place=f"{TOP_PRIORITY - max(0, min(priority, TOP_PRIORITY)):02d}{arrival}",
            arrival=arrival,
            created_at=now,
            run_after=_written(run_after) if run_after is not None else now,
        )
        if dedup_id is not None:
            job.id = named_id(self._sealer, JOB_PURPOSE, f"{topic}:{dedup_id}")
            if await self._jobs.get(job.id) is not None:
                return False
        if not await self._jobs.add(job):
            return False
        await after_commit(("queue", id(self)), self._ring)
        return True

    async def _ring(self) -> None:
        for act in list(self._listeners):
            act()

    async def take(self, topic: str, limit: int, running: Mapping[UUID, int], most_per_group: int) -> Taking:
        now = self._stamp()
        self._resting = {key: rest for key, rest in self._resting.items() if rest[0] > now}
        jobs: list[TakenJob] = []
        more = False
        try:
            async with aclosing(self._candidates(topic, running, most_per_group)) as candidates:
                async for key_id in candidates:
                    more = more or key_id is None or len(jobs) >= limit
                    if len(jobs) >= limit:
                        break
                    job = await self._take_key(topic, key_id) if key_id is not None else None
                    if job is not None:
                        self._served_at[job.group_id] = now
                        jobs.append(job)
        except Exception:
            if not jobs:
                raise
            logger.exception("queue_take_cut_short", extra={"topic": topic, "taken": len(jobs)})
            more = True
        return Taking(jobs, more)

    async def _candidates(
        self, topic: str, running: Mapping[UUID, int], most_per_group: int
    ) -> AsyncIterator[UUID | None]:
        """The keys to try, first of the group with fewest jobs running anywhere; None is one over its share."""
        now = self._stamp()
        held = await self._jobs.find({"topic": topic, "status": JobStatus.TAKEN.value}, HELD_LIMIT, "place")
        counts: Counter[UUID] = Counter()
        apart: dict[UUID, set[UUID]] = defaultdict(set)
        for row in held:
            apart[row.group_id].add(row.key_id)
            if row.held_until is not None and row.held_until > now:
                counts[row.group_id] += 1
            elif row.key_id not in self._resting:
                yield row.key_id
        ready = {"topic": topic, "status": JobStatus.WAITING.value, "run_after": {"lte": now}}
        waiting = await self._jobs.groups(ready)
        turns = [(counts[found], self._served_at.get(found, ""), random.random(), found) for found in waiting]
        heapify(turns)
        given: Counter[UUID] = Counter()
        fronts: dict[UUID, deque[UUID]] = defaultdict(deque)
        while turns:
            count, _, chance, group_id = heappop(turns)
            front = fronts[group_id]
            if not front:
                front.extend(await self._front(ready, group_id, apart[group_id]))
            if not front:
                continue
            if running.get(group_id, 0) + given[group_id] >= most_per_group:
                yield None
                continue
            key_id = front.popleft()
            apart[group_id].add(key_id)
            given[group_id] += 1
            heappush(turns, (count + 1, now, chance, group_id))
            yield key_id

    async def _front(self, ready: dict[str, Any], group_id: UUID, apart: set[UUID]) -> list[UUID]:
        """The next few keys of a group, without the ones being attended however many jobs they have."""
        resting = [key_id for key_id, (_, owner) in self._resting.items() if owner == group_id]
        others = [{"key_id": {"ne": key_id}} for key_id in {*apart, *resting}]
        criteria = {**ready, "group_id": group_id, **({"and": others} if others else {})}
        rows = await self._jobs.find(criteria, FRONT_SIZE, "place")
        return list(dict.fromkeys(row.key_id for row in rows))

    async def _head(self, topic: str, key_id: UUID) -> QueueJob | None:
        rows = await self._jobs.find({"topic": topic, "key_id": key_id, "status": OPEN}, 1, "arrival")
        return rows[0] if rows else None

    def _waits_until(self, head: QueueJob) -> str:
        return (head.held_until or "") if head.status == JobStatus.TAKEN else head.run_after

    def _name(self, topic: str, key_id: UUID) -> str:
        return f"queue:{topic}:{key_id}"

    async def _take_key(self, topic: str, key_id: UUID) -> TakenJob | None:
        head = await self._head(topic, key_id)
        if head is None:
            return None
        if self._waits_until(head) > self._stamp():
            attended = head.status == JobStatus.TAKEN
            self._resting[key_id] = (self._stamp(REST_SECONDS) if attended else head.run_after, head.group_id)
            return None
        name = self._name(topic, key_id)
        if not await self._claims.take(name):
            self._resting[key_id] = (self._stamp(REST_SECONDS), head.group_id)
            return None
        taken = None
        try:
            taken = await self._start(topic, key_id)
        finally:
            if taken is None:
                await self._let_go(name)
        return taken

    async def _let_go(self, name: str) -> None:
        try:
            await self._claims.free(name)
        except Exception:
            logger.exception("work_claim_not_freed")

    async def _start(self, topic: str, key_id: UUID) -> TakenJob | None:
        async with transaction():
            if not await self._claims.is_mine(self._name(topic, key_id)):
                return None
            head = await self._head(topic, key_id)
            if head is None or self._waits_until(head) > self._stamp():
                return None
            died = head.status == JobStatus.TAKEN
            head.attempts += 1
            head.failures += int(died)
            if died and head.failures >= self.rules.max_attempts:
                await self._bury(head, INTERRUPTED)
                return None
            try:
                payload = self._jobs.opened(head)
            except Exception as error:
                head.failures += 1
                await self._again_or_bury(head, type(error).__name__)
                return None
            head.status = JobStatus.TAKEN
            head.held_until = self._stamp(self.rules.held_seconds)
            await self._jobs.update(head)
        return TakenJob(head.id, topic, key_id, head.group_id, payload, head.attempts, head.marks)

    async def _bury(self, row: QueueJob, error: str) -> None:
        row.status, row.held_until, row.error = JobStatus.FAILED, None, error
        await self._jobs.update(row)
        logger.error(
            "queue_job_failed",
            extra={"topic": row.topic, "job_id": str(row.id), "attempts": row.attempts, "error": error},
        )

    async def _mine(self, job: TakenJob) -> QueueJob | None:
        if not await self._claims.is_mine(self._name(job.topic, job.key_id)):
            return None
        row = await self._jobs.get(job.id, for_update=True)
        owned = row is not None and row.status == JobStatus.TAKEN and row.attempts == job.attempt
        return row if owned else None

    async def extend(self, job: TakenJob) -> bool:
        async with transaction():
            row = await self._mine(job)
            if row is None:
                return False
            await self._claims.extend(self._name(job.topic, job.key_id))
            row.held_until = self._stamp(self.rules.held_seconds)
            await self._jobs.update(row)
        return True

    async def mark(self, job: TakenJob) -> None:
        """Counts a step that must not be repeated, before it is done; whoever lost the job stops here."""
        async with transaction():
            row = await self._mine(job)
            if row is None:
                raise JobLostError(str(job.id))
            row.marks += 1
            await self._jobs.update(row)
        job.marks += 1

    async def finish(self, job: TakenJob) -> bool:
        async with transaction():
            if await self._mine(job) is None:
                return False
            await self._jobs.delete(job.id)
            await self._claims.free(self._name(job.topic, job.key_id))
        self._resting.pop(job.key_id, None)
        return True

    def _wait(self, attempt: int) -> float:
        grown = self.rules.first_wait_seconds * self.rules.wait_factor ** min(attempt - 1, 20)
        return min(grown, self.rules.max_wait_seconds) * random.uniform(0.8, 1.2)

    async def fail(self, job: TakenJob, error: str, again: bool = True, counted: bool = True) -> float | None:
        """The seconds until the next attempt, or None if there is not another one."""
        async with transaction():
            row = await self._mine(job)
            if row is None:
                return None
            row.failures += int(counted)
            wait = await self._again_or_bury(row, error, again)
            await self._claims.free(self._name(job.topic, job.key_id))
        self._resting.pop(job.key_id, None)
        return wait

    async def _again_or_bury(self, row: QueueJob, error: str, again: bool = True) -> float | None:
        oldest = self._stamp(-self.rules.max_age_hours * HOUR_SECONDS)
        if not again or row.failures >= self.rules.max_attempts or row.created_at < oldest:
            await self._bury(row, error)
            return None
        wait = self._wait(row.attempts)
        row.status, row.held_until, row.error = JobStatus.WAITING, None, error
        row.run_after = self._stamp(wait)
        await self._jobs.update(row)
        return wait

    async def release(self, job: TakenJob) -> None:
        async with transaction():
            row = await self._mine(job)
            if row is None:
                return
            row.status, row.held_until, row.run_after = JobStatus.WAITING, None, self._stamp()
            await self._jobs.update(row)
            await self._claims.free(self._name(job.topic, job.key_id))
        await self._ring()

    def _beat_id(self, topic: str, worker: str) -> UUID:
        return named_id(self._sealer, BEAT_PURPOSE, f"{topic}:{worker}")

    async def beat(self, topic: str, worker: str, slots: int, served: int) -> None:
        beat = QueueBeat(self._beat_id(topic, worker), topic, slots, served, self._stamp())
        if await self._beats.get(beat.id) is None:
            await self._beats.add(beat)
        else:
            await self._beats.update(beat)

    async def leave(self, topic: str, worker: str) -> None:
        await self._beats.delete(self._beat_id(topic, worker))

    async def state(self, topic: str) -> TopicState:
        waiting = {"topic": topic, "status": JobStatus.WAITING.value}
        oldest = await self._jobs.find(waiting, 1, "arrival")
        age = (self._now() - datetime.fromisoformat(oldest[0].created_at)).total_seconds() if oldest else 0
        alive = {"topic": topic, "seen_at": {"gte": self._stamp(-BEAT_SECONDS)}}
        beats = await self._beats.list_by_fields(alive, limit=None)
        return TopicState(
            topic=topic,
            waiting=await self._jobs.count(waiting),
            running=await self._jobs.count({"topic": topic, "status": JobStatus.TAKEN.value}),
            failed=await self._jobs.count({"topic": topic, "status": JobStatus.FAILED.value}),
            oldest_seconds=max(0, round(age)),
            served_last_minute=sum(beat.served for beat in beats),
            slots=sum(beat.slots for beat in beats),
            workers=len(beats),
        )

    async def purge(self) -> None:
        old = self._stamp(-self.rules.failed_days * DAY_SECONDS)
        failed = {"status": JobStatus.FAILED.value, "created_at": {"lt": old}}
        await self._jobs.purge(failed, batches=10)
        await delete_in_batches(self._beats, {"seen_at": {"lt": self._stamp(-DAY_SECONDS)}}, batches=1)
