import pytest
import sqlalchemy
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import AsyncAdaptedQueuePool

from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine


class FakeSettingsWithDSN:
    postgres_dsn = "postgresql+asyncpg://user:pass@host/db"


class FakeSettingsFull:
    postgres_dsn = None
    postgres_user = "u"
    postgres_password = "p"
    postgres_host = "h"
    postgres_port = 5432
    postgres_db = "d"


def test_engine_uses_direct_dsn(monkeypatch):
    import persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine as mod

    monkeypatch.setattr(mod, "RepoSettings", lambda: FakeSettingsWithDSN())
    get_engine.cache_clear()
    engine = get_engine()
    assert isinstance(engine, AsyncEngine)
    assert engine.url.username == "user"
    assert engine.url.host == "host"
    assert engine.url.database == "db"


def test_engine_builds_url_from_components(monkeypatch):
    import persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine as mod

    monkeypatch.setattr(mod, "RepoSettings", lambda: FakeSettingsFull())
    get_engine.cache_clear()
    engine = get_engine()
    assert isinstance(engine, AsyncEngine)
    assert engine.url.username == "u"
    assert engine.url.host == "h"
    assert engine.url.database == "d"
    assert engine.url.port == 5432


def test_engine_is_cached(monkeypatch):
    import persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine as mod

    monkeypatch.setattr(mod, "RepoSettings", lambda: FakeSettingsWithDSN())
    get_engine.cache_clear()
    assert get_engine() is get_engine()


class FakeSqliteSettings:
    sqlite_path = "data/app.db"


class FakeSqliteSettingsWithoutPath:
    sqlite_path = None


def test_sqlite_engine_uses_the_configured_file(monkeypatch):
    import persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine as mod
    from persistence_kit import Database

    monkeypatch.setattr(mod, "RepoSettings", FakeSqliteSettings)
    get_engine.cache_clear()
    engine = get_engine(Database.SQLITE)
    assert engine.url.drivername == "sqlite+aiosqlite"
    assert engine.url.database == "data/app.db"
    assert get_engine(Database.SQLITE) is engine
    get_engine.cache_clear()


def test_sqlite_engine_requires_a_path(monkeypatch):
    import pytest
    import persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine as mod
    from persistence_kit import Database

    monkeypatch.setattr(mod, "RepoSettings", FakeSqliteSettingsWithoutPath)
    get_engine.cache_clear()
    with pytest.raises(ValueError, match="SQLITE_PATH"):
        get_engine(Database.SQLITE)


def test_sqlite_engine_names_the_missing_extra(monkeypatch):
    import pytest
    import persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine as mod
    from persistence_kit import Database

    monkeypatch.setattr(mod, "RepoSettings", FakeSqliteSettings)
    monkeypatch.setattr(mod, "find_spec", FakeMissingSpec.find)
    get_engine.cache_clear()
    with pytest.raises(ModuleNotFoundError, match=r"persistence-kit\[sqlite\]"):
        get_engine(Database.SQLITE)


class FakeMissingSpec:
    @staticmethod
    def find(_name):
        return None


def test_sqlite_helpers_mirror_postgres_functions():
    from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import _regexp_replace, _translate

    assert _translate("Ñandú", "Ññú", "Nnu") == "Nandu"
    assert _translate(None, "a", "b") is None
    assert _regexp_replace("a--b--c", "-+", " ", "g") == "a b c"
    assert _regexp_replace("a--b--c", "-+", " ", "") == "a b--c"
    assert _regexp_replace(None, "-", " ", "g") is None


async def _ask(engine):
    async with engine.connect() as connection:
        return (await connection.execute(sqlalchemy.text("select 1"))).scalar_one()


async def _drop_pooled_connection(engine):
    async with engine.connect() as connection:
        dropped = (await connection.get_raw_connection()).driver_connection
    await dropped.close()


@pytest.mark.asyncio
async def test_postgres_engine_replaces_a_connection_the_server_dropped(monkeypatch, tmp_path):
    import persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine as mod

    create_async_engine = mod.create_async_engine

    def engine_on_a_file(_url, **kwargs):
        return create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'app.db'}", poolclass=AsyncAdaptedQueuePool, **kwargs
        )

    monkeypatch.setattr(mod, "RepoSettings", FakeSettingsWithDSN)
    monkeypatch.setattr(mod, "create_async_engine", engine_on_a_file)
    get_engine.cache_clear()
    engine = get_engine()
    try:
        assert await _ask(engine) == 1
        await _drop_pooled_connection(engine)
        assert await _ask(engine) == 1
    finally:
        await engine.dispose()
        get_engine.cache_clear()
