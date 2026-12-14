import os
from collections.abc import Callable
from functools import lru_cache
from typing import TypeVar

S = TypeVar("S")


@lru_cache(maxsize=64)
def _read(settings_type: Callable[[], S], declared: tuple[str | None, ...]) -> S:
    return settings_type()


def read_once(settings_type: Callable[[], S], *variables: str) -> S:
    """Build the settings the first time and hand back the same object afterwards.

    Building a ``BaseSettings`` costs milliseconds, too much for what runs on every
    request. ``variables`` are the environment variables the caller depends on: when
    one of them changes, the settings are built again.
    """
    return _read(settings_type, tuple(map(os.environ.get, variables)))
