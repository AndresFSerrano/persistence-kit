import asyncio
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
import pytest_asyncio
from queue_lab import BACKENDS, SLOTS, Diary, emptied, lab_queue, lab_worker, open_lab, until

from persistence_kit.repository import transaction
from persistence_kit.repository_factory import get_repo
from persistence_kit.security import SecretSealer
from persistence_kit.work_queue import (
    JobBusyError,
    JobDone,
    JobLostError,
    JobPostponedError,
    JobRefusedError,
    QueueRules,
    SlotControl,
    WorkerRules,
)

SECRET = "a-secret-only-for-the-tests-of-the-queue"
BRIEF = QueueRules(max_attempts=3, first_wait_seconds=0.05, wait_factor=1, held_seconds=0.6)


@pytest_asyncio.fixture(params=BACKENDS)
async def lab(request, tmp_path, monkeypatch):
    async with open_lab(request.param, tmp_path, monkeypatch) as opened:
        yield opened


@pytest.fixture
def topic(lab) -> str:
    return f"lab-{uuid4().hex}"


async def _filled(queue, topic: str, keys: int, each: int, group_id=None) -> None:
    groups = [group_id or uuid4() for _ in range(keys)]
    for number in range(each):
        for key, owner in enumerate(groups):
            await queue.put(topic, f"k{key}", f"k{key}/{number}", group_id=owner)


@pytest.mark.asyncio
async def test_one_person_goes_in_order_and_several_at_once(topic):
    queue, diary = lab_queue(), Diary()
    await _filled(queue, topic, keys=6, each=4)
    worker = lab_worker(queue, topic, diary)
    worker.start()
    await emptied(topic)
    await worker.stop()
    assert diary.seen == {f"k{key}": [0, 1, 2, 3] for key in range(6)}
    assert not diary.overlapped and diary.most > 1


@pytest.mark.asyncio
async def test_two_workers_never_take_the_same_nor_mix_a_person(topic):
    diaries, workers = [Diary(), Diary()], []
    queues = [lab_queue(), lab_queue()]
    await _filled(queues[0], topic, keys=8, each=5)
    shared, half = Diary(), WorkerRules(min_slots=4, max_slots=4, round_seconds=0.05)
    for queue, own in zip(queues, diaries, strict=True):

        async def attend(job, own=own):
            own.seen["all"].append(1)
            await shared(job)

        workers.append(lab_worker(queue, topic, attend, half))
    for worker in workers:
        worker.start()
    await emptied(topic)
    for worker in workers:
        await worker.stop()
    shares = [len(own.seen["all"]) for own in diaries]
    assert shared.seen == {f"k{key}": [0, 1, 2, 3, 4] for key in range(8)}
    assert not shared.overlapped
    assert sum(shares) == 40 and min(shares) > 0


@pytest.mark.asyncio
async def test_the_same_job_comes_in_once(topic):
    queue = lab_queue()
    first = await queue.put(topic, "k", "k/0", dedup_id="one")
    again = await asyncio.gather(*(queue.put(topic, "k", "k/0", dedup_id="one") for _ in range(5)))
    async with transaction():
        inside = await queue.put(topic, "k", "k/0", dedup_id="one")

    assert (first, again, inside, (await queue.state(topic)).waiting) == (True, [False] * 5, False, 1)


@pytest.mark.asyncio
async def test_the_job_of_a_dead_process_goes_to_another_and_the_dead_one_changes_nothing(topic):
    dead, alive, diary = lab_queue(rules=BRIEF), lab_queue(rules=BRIEF), Diary()
    await _filled(dead, topic, keys=1, each=2)
    [lost] = (await dead.take(topic, 5, {}, 5)).jobs
    assert (await alive.take(topic, 5, {}, 5)).jobs == []
    worker = lab_worker(alive, topic, diary)
    worker.start()
    await emptied(topic)
    await worker.stop()
    with pytest.raises(JobLostError):
        await dead.mark(lost)

    assert (diary.seen, await dead.finish(lost), await dead.extend(lost)) == ({"k0": [0, 1]}, False, False)


@pytest.mark.asyncio
async def test_a_long_job_keeps_its_turn_past_the_lease(topic):
    queue, other, diary = lab_queue(rules=BRIEF), lab_queue(rules=BRIEF), Diary(seconds=1.6)
    await queue.put(topic, "k", "k/0")
    worker = lab_worker(queue, topic, diary)
    worker.start()
    await asyncio.sleep(1.2)
    stolen = (await other.take(topic, 5, {}, 5)).jobs
    await emptied(topic)
    await worker.stop()

    assert (stolen, diary.seen) == ([], {"k": [0]})


@pytest.mark.asyncio
async def test_what_keeps_failing_is_counted_apart_and_lets_the_next_one_pass(topic):
    queue, diary, tried = lab_queue(), Diary(), []

    async def attend(job):
        if job.payload == "k/0":
            tried.append(job.attempt)
            raise RuntimeError("no")
        await diary(job)

    for number in range(3):
        await queue.put(topic, "k", f"k/{number}")
    worker = lab_worker(queue, topic, attend)
    worker.start()
    await emptied(topic)
    await worker.stop()
    tried, seen, state = tried, diary.seen, await queue.state(topic)
    assert (tried, seen) == ([1, 2, 3], {"k": [1, 2]})
    assert (state.failed, state.waiting, state.running) == (1, 0, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "tries", "failed"),
    [(JobRefusedError, 1, 1), (JobBusyError, 3, 1), (JobPostponedError, 5, 0)],
)
async def test_each_kind_of_failure_has_its_own_patience(topic, error, tries, failed):
    queue, tried = lab_queue(), []

    async def attend(job):
        tried.append(job.attempt)
        if len(tried) < 5:
            raise error

    await queue.put(topic, "k", "k/0")
    worker = lab_worker(queue, topic, attend)
    worker.start()
    await emptied(topic)
    await worker.stop()

    assert (len(tried), (await queue.state(topic)).failed) == (tries, failed)


@pytest.mark.asyncio
async def test_a_job_that_kills_its_process_every_time_ends_among_the_failed(topic):
    rules = QueueRules(max_attempts=3, held_seconds=0.01)
    await lab_queue(rules=rules).put(topic, "k", "k/0")
    taken = 0
    for _ in range(6):
        taken += len((await lab_queue(rules=rules).take(topic, 1, {}, 5)).jobs)
        await asyncio.sleep(0.05)

    assert (taken, (await lab_queue().state(topic)).failed) == (3, 1)


@pytest.mark.asyncio
async def test_a_flood_of_one_group_leaves_room_for_the_others(topic):
    queue, diary, noisy, quiet = lab_queue(), Diary(seconds=0.6), uuid4(), uuid4()
    for number in range(40):
        await queue.put(topic, f"n{number}", f"n{number}/0", group_id=noisy)
    worker = lab_worker(queue, topic, diary)
    worker.start()

    async def crowded() -> bool:
        return worker.slots(topic) == SLOTS.max_slots and diary.most >= 6

    await until(crowded)
    await queue.put(topic, "quiet", "quiet/0", group_id=quiet)

    async def answered() -> bool:
        return bool(diary.seen["quiet"])

    await until(answered)
    left = (await queue.state(topic)).waiting
    await emptied(topic, 40)
    await worker.stop()

    assert diary.most_of[noisy] <= 6
    assert left > 5


@pytest.mark.asyncio
async def test_the_important_goes_first_and_what_is_for_later_waits(topic):
    queue = lab_queue()
    await queue.put(topic, "a", "a/0")
    await queue.put(topic, "b", "b/0", priority=5)
    await queue.put(topic, "c", "c/0", priority=9, run_after=datetime.now(timezone.utc) + timedelta(hours=1))

    assert [job.payload for job in (await queue.take(topic, 5, {}, 5)).jobs] == ["b/0", "a/0"]


@pytest.mark.asyncio
async def test_stopping_ends_what_it_can_and_gives_back_the_rest(topic):
    queue, done = lab_queue(), []

    async def attend(job):
        await asyncio.sleep(3 if job.payload == "short" else 30)
        done.append(job.payload)

    for name in ("short", "long"):
        await queue.put(topic, name, name, group_id=uuid4())
    worker = lab_worker(queue, topic, attend, WorkerRules(2, 4, round_seconds=0.05, stop_seconds=6))
    worker.start()

    async def both() -> bool:
        return (await queue.state(topic)).running == 2

    await until(both)
    await queue.put(topic, "late", "late")
    await worker.stop()
    state = await queue.state(topic)
    other = lab_queue()
    again = {job.payload: job.attempt for job in (await other.take(topic, 5, {}, 5)).jobs}

    assert (done, state.running, state.workers) == (["short"], 0, 0)
    assert again["long"] == 2


@pytest.mark.asyncio
async def test_a_database_that_blinks_does_not_attend_a_job_twice(topic, monkeypatch):
    queue, diary, tries = lab_queue(), Diary(), []
    finish = queue.finish

    async def blinks_once(job):
        tries.append(job.attempt)
        if len(tries) == 1:
            raise ConnectionError
        return await finish(job)

    monkeypatch.setattr(queue, "finish", blinks_once)
    await queue.put(topic, "k", "k/0")
    worker = lab_worker(queue, topic, diary)
    worker.start()
    await emptied(topic)
    await worker.stop()

    assert (tries, diary.seen) == ([1, 1], {"k": [0]})


@pytest.mark.asyncio
async def test_what_follows_a_job_runs_when_it_is_out_of_the_queue(topic):
    queue, seen = lab_queue(), []

    async def after() -> None:
        seen.append((await queue.state(topic)).running)

    async def attend(job):
        return JobDone(after=after)

    await queue.put(topic, "k", "k/0")
    worker = lab_worker(queue, topic, attend)
    worker.start()

    async def told() -> bool:
        return bool(seen)

    await until(told)
    await worker.stop()

    assert seen == [0]


@pytest.mark.asyncio
async def test_what_a_job_carries_is_sealed_in_the_database(topic):
    queue = lab_queue(sealer=SecretSealer(SECRET))
    await queue.put(topic, "ana@example.org", "Hello", dedup_id="ana@example.org")
    [row] = await get_repo("queue_job").list_by_fields({"topic": topic})
    [job] = (await queue.take(topic, 1, {}, 1)).jobs

    assert "ana@example.org" not in str(row) and "Hello" not in str(row)
    assert job.payload == "Hello"


@pytest.mark.asyncio
async def test_a_job_kept_before_the_queue_was_sealed_is_still_read(topic):
    await lab_queue().put(topic, "k", "Hello")
    [job] = (await lab_queue(sealer=SecretSealer(SECRET)).take(topic, 1, {}, 1)).jobs

    assert job.payload == "Hello"


@pytest.mark.asyncio
async def test_a_job_that_does_not_open_is_counted_and_does_not_stop_the_others(topic):
    other = lab_queue(sealer=SecretSealer(SECRET[::-1]))
    await other.put(topic, "closed", "no", priority=9)
    queue = lab_queue(sealer=SecretSealer(SECRET))
    await queue.put(topic, "k", "Hello")
    seen = []
    for _ in range(4):
        seen += [job.payload for job in (await queue.take(topic, 5, {}, 5)).jobs]
        await asyncio.sleep(0.1)
    [row] = await get_repo("queue_job").list_by_fields({"topic": topic, "status": "failed"})

    assert seen == ["Hello"]
    assert (row.attempts, row.error) == (3, "SealedSecretError")


@pytest.mark.asyncio
async def test_what_was_already_taken_is_attended_when_the_store_fails_halfway(topic, monkeypatch):
    queue = lab_queue()
    for name in ("a", "b"):
        await queue.put(topic, name, name)
    take_key, tries = queue._take_key, []

    async def fails_second(*asked):
        tries.append(asked)
        if len(tries) == 2:
            raise ConnectionError
        return await take_key(*asked)

    monkeypatch.setattr(queue, "_take_key", fails_second)
    taking = await queue.take(topic, 5, {}, 5)

    assert [job.payload for job in taking.jobs] == ["a"] and taking.more


@pytest.mark.asyncio
async def test_a_job_put_in_a_transaction_comes_in_and_rings_only_if_it_commits(topic):
    queue, rung = lab_queue(), []

    def ring() -> None:
        rung.append(topic)

    queue.add_listener(ring)
    with pytest.raises(RuntimeError):
        async with transaction():
            await queue.put(topic, "k", "undone", dedup_id="one")
            raise RuntimeError
    undone = list(rung)
    async with transaction():
        assert await queue.put(topic, "k", "kept", dedup_id="one")
        inside = list(rung)

    assert (undone, inside, rung) == ([], [], [topic])
    assert [job.payload for job in (await queue.take(topic, 5, {}, 5)).jobs] == ["kept"]


@pytest.mark.asyncio
async def test_marks_tell_the_next_attempt_what_was_started(topic):
    queue, marks = lab_queue(), []

    async def attend(job):
        marks.append(job.marks)
        await queue.mark(job)
        if len(marks) == 1:
            raise RuntimeError("after the step that must not be repeated")

    await queue.put(topic, "k", "k/0")
    worker = lab_worker(queue, topic, attend)
    worker.start()
    await emptied(topic)
    await worker.stop()

    assert marks == [0, 1]


@pytest.mark.asyncio
async def test_a_postponed_job_is_given_up_after_a_day(topic):
    late = [timedelta()]

    def now() -> datetime:
        return datetime.now(timezone.utc) + late[0]

    queue = lab_queue(now=now)
    await queue.put(topic, "k", "k/0")
    [first] = (await queue.take(topic, 1, {}, 1)).jobs
    waits = await queue.fail(first, "Down", counted=False)
    late[0] = timedelta(hours=25)
    [second] = (await queue.take(topic, 1, {}, 1)).jobs

    assert waits is not None and await queue.fail(second, "Down", counted=False) is None
    assert (await queue.state(topic)).failed == 1


@pytest.mark.asyncio
async def test_old_failures_are_erased(topic):
    queue = lab_queue(rules=QueueRules(failed_days=0))
    await queue.put(topic, "k", "k/0")
    [job] = (await queue.take(topic, 1, {}, 1)).jobs
    await queue.fail(job, "No", again=False)
    before = (await queue.state(topic)).failed
    await asyncio.sleep(0.01)
    await queue.purge()

    assert (before, (await queue.state(topic)).failed) == (1, 0)


def test_slots_grow_with_the_work_fall_when_the_destination_suffers_and_climb_slowly():
    control, now = SlotControl(2, 16, slow_seconds=10), 0.0
    grown = []
    for _ in range(4):
        control.press(now)
        grown.append(control.slots)
        now += 1
    assert grown == [4, 8, 16, 16]

    control.strain(now)
    control.strain(now)
    assert control.slots == 8
    control.press(now + 1)
    assert control.slots == 8
    climbed = []
    for step in range(1, 4):
        control.press(now + 5 * step)
        climbed.append(control.slots)
    assert climbed == [9, 10, 11]

    now += 100
    for _ in range(12):
        control.measure(30, now)
    assert control.slots == 5
    for step in range(1, 5):
        control.rest(now + 20 * step)
    assert control.slots == 2


@pytest.mark.asyncio
async def test_the_slots_of_a_worker_fall_with_a_busy_destination(topic):
    queue, suffers = lab_queue(), [False]

    async def attend(job):
        await asyncio.sleep(0.05)
        if suffers[0]:
            raise JobPostponedError

    for number in range(80):
        await queue.put(topic, f"k{number}", f"k{number}/0", group_id=uuid4())
    worker = lab_worker(queue, topic, attend, WorkerRules(2, 8, round_seconds=0.05, stop_seconds=1))
    worker.start()

    async def grown() -> bool:
        return worker.slots(topic) == 8

    await until(grown)
    suffers[0] = True

    async def fallen() -> bool:
        return worker.slots(topic) < 8

    await until(fallen)
    found = worker.slots(topic)
    await worker.stop()

    assert found == 4
