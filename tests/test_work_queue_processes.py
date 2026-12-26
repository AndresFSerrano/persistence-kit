import asyncio
import os
import signal
import subprocess
import sys
import time
from collections import defaultdict
from itertools import pairwise
from pathlib import Path
from uuid import uuid4

import pytest
import pytest_asyncio
from queue_lab import emptied, lab_queue, only_postgres, open_lab, until

PROGRAM = Path(__file__).with_name("queue_program.py")
APART = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
ASK_TO_END = getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM)
pytestmark = [only_postgres, pytest.mark.asyncio]


def _moment(line: list[str]) -> float:
    return float(line[3])


class Workers:
    def __init__(self, topic: str, folder: Path) -> None:
        self.topic = topic
        self._folder = folder
        self.opened: list[subprocess.Popen] = []

    def lines(self) -> list[list[str]]:
        found = [line.split() for book in self._folder.glob("*.book") for line in book.read_text().splitlines()]
        return sorted(found, key=_moment)

    def told(self, step: str) -> list[str]:
        return [line[2] for line in self.lines() if line[1] == step]

    async def start(self, count: int, held_seconds: float = 60) -> list[subprocess.Popen]:
        command = [sys.executable, str(PROGRAM), self.topic, str(self._folder), str(held_seconds)]
        self.opened += [subprocess.Popen(command, env=dict(os.environ), creationflags=APART) for _ in range(count)]

        async def ready() -> bool:
            return len(self.told("ready")) == len(self.opened)

        await until(ready, 40)
        return self.opened

    async def began(self, count: int) -> None:
        async def enough() -> bool:
            return len(self.told("start")) == count

        await until(enough, 30)


@pytest_asyncio.fixture
async def workers(tmp_path, monkeypatch):
    async with open_lab("postgres", tmp_path, monkeypatch, name="processes"):
        found = Workers(f"lab-{uuid4().hex}", tmp_path)
        yield found
        for process in found.opened:
            process.kill()
            process.wait()


def _spans(lines: list[list[str]]) -> dict[str, list[tuple[str, float, float]]]:
    began: dict[str, float] = {}
    spans: dict[str, list[tuple[str, float, float]]] = defaultdict(list)
    for _, step, name, moment in lines:
        if step == "start":
            assert name not in began, "a job ran twice"
            began[name] = float(moment)
        elif step == "end":
            key, _, number = name.partition("/")
            spans[key].append((number, began[name], float(moment)))
    return spans


async def test_two_processes_share_the_work_without_repeating_or_mixing_a_key(workers):
    await workers.start(2)
    queue = lab_queue()
    for number in range(5):
        for key in range(12):
            await queue.put(workers.topic, f"k{key}", f"k{key}/{number} 0.05", group_id=uuid4())
    await emptied(workers.topic, 60)

    spans = _spans(workers.lines())
    assert len(spans) == 12
    for found in spans.values():
        assert [number for number, _, _ in found] == ["0", "1", "2", "3", "4"]
        assert all(before[2] <= after[1] for before, after in pairwise(found))
    assert len({line[0] for line in workers.lines() if line[1] == "end"}) == 2


async def test_asked_to_end_it_finishes_the_short_and_gives_back_the_long(workers):
    [process] = await workers.start(1)
    queue = lab_queue()
    await queue.put(workers.topic, "short", "short/0 0.7", group_id=uuid4())
    await queue.put(workers.topic, "long", "long/0 60", group_id=uuid4())
    await workers.began(2)

    started = time.monotonic()
    process.send_signal(ASK_TO_END)
    assert await asyncio.to_thread(process.wait, 20) == 0
    assert time.monotonic() - started < 6
    assert (workers.told("end"), workers.told("bye")) == (["short/0"], ["-"])
    state = await queue.state(workers.topic)
    left = [job.payload for job in (await queue.take(workers.topic, 5, {}, 5)).jobs]
    assert (state.waiting, state.running, left) == (1, 0, ["long/0 60"])


async def test_the_work_of_a_killed_process_goes_to_the_other(workers):
    [first] = await workers.start(1, held_seconds=2)
    await lab_queue().put(workers.topic, "k", "k/0 1.5", group_id=uuid4())
    await workers.began(1)
    first.kill()
    first.wait()
    await workers.start(1)
    await emptied(workers.topic, 30)
    assert (workers.told("start"), workers.told("end")) == (["k/0", "k/0"], ["k/0"])
