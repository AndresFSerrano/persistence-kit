from __future__ import annotations

from functools import lru_cache

from persistence_kit.events.contracts import Events
from persistence_kit.events.errors import EventsConfigError
from persistence_kit.settings.app_settings import PersistenceKitSettings
from persistence_kit.settings.constants import Database
from persistence_kit.settings.queue_settings import EventsBackend


@lru_cache
def _events_cached(backend: EventsBackend, channel: str) -> Events:
    if backend is EventsBackend.MEMORY:
        from persistence_kit.events.memory import MemoryEvents

        return MemoryEvents()

    if backend is EventsBackend.POSTGRES:
        from persistence_kit.events.postgres import PostgresEvents

        return PostgresEvents(channel)

    raise EventsConfigError(f"Unsupported events backend: '{backend}'.")


def _backend_of(settings: PersistenceKitSettings) -> EventsBackend:
    if settings.events_backend is not None:
        return settings.events_backend
    return EventsBackend.POSTGRES if settings.repo_database is Database.POSTGRES else EventsBackend.MEMORY


def get_events(settings: PersistenceKitSettings | None = None) -> Events:
    """The events chosen by `EVENTS_BACKEND`; without it, the ones of Postgres if `REPO_DATABASE` is it, else memory."""
    settings = settings or PersistenceKitSettings()
    if not settings.events_channel:
        raise EventsConfigError("EVENTS_CHANNEL cannot be empty.")
    return _events_cached(_backend_of(settings), settings.events_channel)


def reset_events() -> None:
    _events_cached.cache_clear()
