from dataclasses import dataclass
from uuid import UUID

import pytest

from persistence_kit import Database
from persistence_kit.cache import factory as cache_factory
from persistence_kit.cache import get_cache, reset_cache
from persistence_kit.repository import idempotency
from persistence_kit.repository.memory_repo.memory_repo import MemoryRepository
from persistence_kit.repository.transaction import transaction
from persistence_kit.repository_factory.factory import repository_factory as rf
from persistence_kit.settings.cache_settings import CacheSettings
from persistence_kit.settings.read_once import read_once
from persistence_kit.settings.repo_settings import RepoSettings


@dataclass
class Note:
    id: UUID
    text: str


class Counter:
    def __init__(self, settings_type):
        self.settings_type = settings_type
        self.built = 0

    def __call__(self):
        self.built += 1
        return self.settings_type()


@pytest.fixture(autouse=True)
def fresh():
    rf._repo_cached.cache_clear()
    reset_cache()
    yield
    rf._repo_cached.cache_clear()
    reset_cache()


@pytest.fixture
def notes(monkeypatch):
    def config(entity_key):
        return {"entity": Note, "collection": "notes", "unique": {}}

    monkeypatch.setattr(rf, "get_entity_config", config)


def test_many_repositories_build_the_settings_once(monkeypatch, notes):
    monkeypatch.setenv("REPO_DATABASE", "memory")
    settings = Counter(RepoSettings)
    monkeypatch.setattr(rf, "RepoSettings", settings)
    rf.get_repo("first")
    built = settings.built
    for name in ("first", "second", "third"):
        for _ in range(20):
            rf.get_repo(name)
    assert settings.built == built + 2


def test_a_change_of_the_database_is_seen_without_clearing_anything(monkeypatch, notes):
    chosen = []

    def remember(entity_key, resolved):
        chosen.append(resolved)

    monkeypatch.setattr(rf, "_repo_cached", remember)
    for value in ("memory", "sqlite", "memory"):
        monkeypatch.setenv("REPO_DATABASE", value)
        rf.get_repo("notes")
    monkeypatch.delenv("REPO_DATABASE")
    rf.get_repo("notes")
    assert chosen == [Database.MEMORY, Database.SQLITE, Database.MEMORY, Database.MEMORY]


def test_the_same_repository_comes_back(monkeypatch, notes):
    monkeypatch.setenv("REPO_DATABASE", "memory")
    repository = rf.get_repo("notes")
    assert isinstance(repository, MemoryRepository)
    assert rf.get_repo("notes") is repository


def test_the_cache_builds_its_settings_once(monkeypatch):
    monkeypatch.setenv("CACHE_BACKEND", "memory")
    monkeypatch.delenv("CACHE_NAMESPACE", raising=False)
    settings = Counter(CacheSettings)
    monkeypatch.setattr(cache_factory, "CacheSettings", settings)
    for _ in range(50):
        get_cache("access")
    assert settings.built == 1
    monkeypatch.setenv("CACHE_NAMESPACE", "other-app")
    for _ in range(50):
        get_cache("access")
    assert settings.built == 2


@pytest.mark.asyncio
async def test_claiming_keys_builds_the_settings_once(monkeypatch):
    monkeypatch.setenv("REPO_DATABASE", "memory")
    settings = Counter(RepoSettings)
    monkeypatch.setattr(idempotency, "RepoSettings", settings)
    for number in range(10):
        async with transaction(idempotency_key=f"read-once-{number}"):
            pass
    assert settings.built == 1


def test_wrong_settings_keep_failing(monkeypatch):
    monkeypatch.setenv("REPO_DATABASE", "abacus")
    for _ in range(2):
        with pytest.raises(ValueError, match="repo_database"):
            read_once(RepoSettings, "REPO_DATABASE")
    monkeypatch.setenv("REPO_DATABASE", "memory")
    assert read_once(RepoSettings, "REPO_DATABASE").repo_database is Database.MEMORY


def test_each_kind_of_settings_is_kept_apart(monkeypatch):
    monkeypatch.delenv("REPO_DATABASE", raising=False)
    assert isinstance(read_once(RepoSettings, "REPO_DATABASE"), RepoSettings)
    assert isinstance(read_once(CacheSettings, "REPO_DATABASE"), CacheSettings)
