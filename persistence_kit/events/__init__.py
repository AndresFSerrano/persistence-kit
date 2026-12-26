from importlib import import_module

from persistence_kit.events.contracts import NO_GROUP, ChangeEvent, Events, EventSubscription
from persistence_kit.events.errors import EventsConfigError, EventsCutError, EventsError
from persistence_kit.events.factory import get_events, reset_events
from persistence_kit.settings.queue_settings import EventsBackend

_LAZY_EXPORTS = {
    "MemoryEvents": ("persistence_kit.events.memory", "MemoryEvents", None),
    "PostgresEvents": ("persistence_kit.events.postgres", "PostgresEvents", None),
    "EventStream": ("persistence_kit.events.stream", "EventStream", "api"),
    "ServiceEventSource": ("persistence_kit.events.source", "ServiceEventSource", "restclient"),
    "build_service_events": ("persistence_kit.events.source", "build_service_events", "restclient"),
}

__all__ = [
    "NO_GROUP",
    "ChangeEvent",
    "Events",
    "EventSubscription",
    "EventsError",
    "EventsConfigError",
    "EventsCutError",
    "EventsBackend",
    "get_events",
    "reset_events",
    *_LAZY_EXPORTS,
]


def __getattr__(name: str):
    if name not in _LAZY_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name, extra_name = _LAZY_EXPORTS[name]
    try:
        module = import_module(module_name)
    except ModuleNotFoundError as exc:
        if extra_name is None:
            raise
        raise ModuleNotFoundError(
            f"{name} requires the optional capability '{extra_name}'. "
            f"Install it with: pip install 'persistence-kit[{extra_name}]'"
        ) from exc
    value = getattr(module, attr_name)
    globals()[name] = value
    return value
