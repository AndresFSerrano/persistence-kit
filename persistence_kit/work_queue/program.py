from persistence_kit.bootstrap.exit_signals import exit_requested
from persistence_kit.events.contracts import Events
from persistence_kit.work_queue.worker import QueueWorker


async def run_worker(worker: QueueWorker, events: Events) -> None:
    """The whole life of a process that only attends the queue: it ends in order when it is asked to."""
    asked = exit_requested()
    events.start()
    worker.start()
    try:
        await asked.wait()
    finally:
        await worker.stop()
        await events.aclose()
