from __future__ import annotations

from collections.abc import Mapping
from functools import lru_cache, partial
from typing import TYPE_CHECKING

from persistence_kit.events.contracts import Events
from persistence_kit.events.factory import get_events
from persistence_kit.settings.app_settings import PersistenceKitSettings
from persistence_kit.settings.constants import Database
from persistence_kit.settings.queue_settings import QueueBackend, QueueWorkerPlace
from persistence_kit.work_queue.contracts import JobHandler, QueueRules, WorkerRules, WorkQueue
from persistence_kit.work_queue.errors import QueueConfigError

if TYPE_CHECKING:
    from persistence_kit.work_queue.rows import Sealer
    from persistence_kit.work_queue.worker import QueueWorker

STORED_IN = (Database.MEMORY, Database.SQLITE, Database.POSTGRES)


@lru_cache
def _sealer_cached(secret: str, keys: str) -> Sealer:
    from persistence_kit.security.sealing import SecretSealer

    return SecretSealer(secret, keys=keys)


@lru_cache
def _repository_queue_cached(
    database: Database, rules: QueueRules, group_field: str, sealer: Sealer | None, events: Events
) -> WorkQueue:
    from persistence_kit.repository_factory.factory.repository_factory import get_repo
    from persistence_kit.repository_factory.registry.entity_registry import get_entity_config
    from persistence_kit.work_queue.claims import WorkClaims
    from persistence_kit.work_queue.entities import BEAT_KEY, CLAIM_KEY, JOB_KEY, register_queue_entities
    from persistence_kit.work_queue.repository_queue import RepositoryWorkQueue
    from persistence_kit.work_queue.rows import JobRows
    from persistence_kit.work_queue.worker import ring

    register_queue_entities(group_field)
    jobs = get_repo(JOB_KEY)
    queue = RepositoryWorkQueue(
        JobRows(jobs, get_entity_config(JOB_KEY)["entity"], database, group_field, sealer),
        get_repo(BEAT_KEY),
        WorkClaims(get_repo(CLAIM_KEY), database, sealer, held_seconds=rules.held_seconds),
        rules,
        sealer,
    )
    queue.add_listener(partial(ring, events))
    return queue


def _ensure_possible(settings: PersistenceKitSettings) -> None:
    if settings.queue_max_slots < settings.queue_min_slots:
        raise QueueConfigError("QUEUE_MAX_SLOTS cannot be lower than QUEUE_MIN_SLOTS.")
    if settings.repo_database not in STORED_IN:
        raise QueueConfigError("The queue needs transactions: set REPO_DATABASE to postgres, sqlite or memory.")
    if settings.queue_worker is QueueWorkerPlace.OUTSIDE and settings.repo_database is not Database.POSTGRES:
        raise QueueConfigError("QUEUE_WORKER=outside needs REPO_DATABASE=postgres.")


def get_work_queue(settings: PersistenceKitSettings | None = None, *, sealer: Sealer | None = None) -> WorkQueue:
    """The queue chosen by `QUEUE_BACKEND`, sealed with `sealer` or else `QUEUE_SEALING_SECRET`, if any."""
    settings = settings or PersistenceKitSettings()
    if settings.queue_backend is not QueueBackend.REPOSITORY:
        raise QueueConfigError(f"Unsupported queue backend: '{settings.queue_backend}'.")
    _ensure_possible(settings)
    if sealer is None and settings.queue_sealing_secret:
        sealer = _sealer_cached(settings.queue_sealing_secret, settings.queue_sealing_keys)
    rules = QueueRules(
        max_attempts=settings.queue_attempts,
        held_seconds=settings.queue_held_seconds,
        failed_days=settings.queue_failed_days,
    )
    return _repository_queue_cached(
        settings.repo_database, rules, settings.queue_group_field, sealer, get_events(settings)
    )


async def open_work_queue(
    settings: PersistenceKitSettings | None = None, *, sealer: Sealer | None = None
) -> WorkQueue:
    """The queue with its tables created; call it once at startup, inside `run_startup_bootstrap`."""
    from persistence_kit.repository_factory.factory.repository_factory import provide_repo
    from persistence_kit.work_queue.entities import QUEUE_ENTITY_KEYS

    queue = get_work_queue(settings, sealer=sealer)
    for key in QUEUE_ENTITY_KEYS:
        await provide_repo(key)()
    return queue


def build_queue_worker(
    handlers: Mapping[str, JobHandler],
    settings: PersistenceKitSettings | None = None,
    *,
    sealer: Sealer | None = None,
) -> QueueWorker:
    """A worker over the configured queue, one handler for each topic; it also hears the jobs of other processes."""
    from persistence_kit.work_queue.worker import QueueWorker

    settings = settings or PersistenceKitSettings()
    rules = WorkerRules(
        min_slots=settings.queue_min_slots,
        max_slots=settings.queue_max_slots,
        group_share=settings.queue_group_share,
        slow_seconds=settings.queue_slow_seconds,
        round_seconds=settings.queue_round_seconds,
        stop_seconds=settings.queue_stop_seconds,
    )
    return QueueWorker(get_work_queue(settings, sealer=sealer), handlers, rules, get_events(settings))


def reset_work_queue() -> None:
    _repository_queue_cached.cache_clear()
    _sealer_cached.cache_clear()
