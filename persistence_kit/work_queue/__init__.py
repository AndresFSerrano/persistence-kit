from importlib import import_module

from persistence_kit.events.contracts import NO_GROUP
from persistence_kit.settings.queue_settings import QueueBackend, QueueWorkerPlace
from persistence_kit.work_queue.contracts import (
    JobDone,
    JobHandler,
    QueueRules,
    TakenJob,
    Taking,
    TopicState,
    WorkerRules,
    WorkQueue,
)
from persistence_kit.work_queue.errors import (
    JobBusyError,
    JobLostError,
    JobPostponedError,
    JobRefusedError,
    QueueConfigError,
    QueueError,
)
from persistence_kit.work_queue.factory import (
    build_queue_worker,
    get_work_queue,
    open_work_queue,
    reset_work_queue,
)

_LAZY_EXPORTS = {
    "RepositoryWorkQueue": ("persistence_kit.work_queue.repository_queue", "RepositoryWorkQueue"),
    "QueueWorker": ("persistence_kit.work_queue.worker", "QueueWorker"),
    "SlotControl": ("persistence_kit.work_queue.slot_control", "SlotControl"),
    "WorkClaims": ("persistence_kit.work_queue.claims", "WorkClaims"),
    "JobRows": ("persistence_kit.work_queue.rows", "JobRows"),
    "JobStatus": ("persistence_kit.work_queue.entities", "JobStatus"),
    "QUEUE_ENTITY_KEYS": ("persistence_kit.work_queue.entities", "QUEUE_ENTITY_KEYS"),
    "register_queue_entities": ("persistence_kit.work_queue.entities", "register_queue_entities"),
    "queue_state": ("persistence_kit.work_queue.state", "queue_state"),
    "watch_queue": ("persistence_kit.work_queue.state", "watch_queue"),
    "run_worker": ("persistence_kit.work_queue.program", "run_worker"),
}

__all__ = [
    "NO_GROUP",
    "WorkQueue",
    "TakenJob",
    "Taking",
    "JobDone",
    "JobHandler",
    "QueueRules",
    "WorkerRules",
    "TopicState",
    "QueueError",
    "QueueConfigError",
    "JobLostError",
    "JobRefusedError",
    "JobBusyError",
    "JobPostponedError",
    "QueueBackend",
    "QueueWorkerPlace",
    "get_work_queue",
    "open_work_queue",
    "build_queue_worker",
    "reset_work_queue",
    *_LAZY_EXPORTS,
]


def __getattr__(name: str):
    if name not in _LAZY_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = _LAZY_EXPORTS[name]
    value = getattr(import_module(module_name), attr_name)
    globals()[name] = value
    return value
