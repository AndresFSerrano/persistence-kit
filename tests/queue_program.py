"""A worker in its own process, for the tests: it writes in its own file what it attends until it is told to end."""

import asyncio
import os
import sys
import time
from pathlib import Path

from queue_lab import lab_queue, lab_worker

from persistence_kit.events import MemoryEvents
from persistence_kit.work_queue import QueueRules, TakenJob, WorkerRules, run_worker
from persistence_kit.work_queue.entities import register_queue_entities

RULES = WorkerRules(min_slots=2, max_slots=4, round_seconds=0.05, stop_seconds=1)


async def run(topic: str, folder: str, held_seconds: float) -> None:
    register_queue_entities()
    book = Path(folder) / f"{os.getpid()}.book"

    def write(line: str) -> None:
        with book.open("a", encoding="utf-8") as opened:
            opened.write(f"{os.getpid()} {line} {time.time()}\n")

    async def attend(job: TakenJob) -> None:
        name, _, seconds = job.payload.partition(" ")
        write(f"start {name}")
        await asyncio.sleep(float(seconds))
        write(f"end {name}")

    queue = lab_queue(rules=QueueRules(held_seconds=held_seconds))
    running = asyncio.create_task(run_worker(lab_worker(queue, topic, attend, RULES), MemoryEvents()))
    await asyncio.sleep(0)
    write("ready -")
    await running
    write("bye -")


if __name__ == "__main__":
    asyncio.run(run(sys.argv[1], sys.argv[2], float(sys.argv[3])))
