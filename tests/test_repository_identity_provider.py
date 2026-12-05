import time
from uuid import uuid4

import jwt
import pytest
import pytest_asyncio
from fastapi import HTTPException

from persistence_kit import Database
from persistence_kit.mail.memory import MemoryMailSender
from persistence_kit.repository.memory_repo.memory_repo import MemoryRepository
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine
from persistence_kit.repository_factory.factory.repository_factory import _init_registry, _repo_cached, get_repo
from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG
from persistence_kit.security.identity_records import (
    IDENTITY_REFRESH_TOKEN_KEY,
    IDENTITY_RESET_CODE_KEY,
    IDENTITY_USER_KEY,
    IdentityResetCode,
    ensure_identity_entities_registered,
    register_identity_entities,
)
from persistence_kit.security.passwords import ScryptCost, hash_password, needs_rehash, verify_password
from persistence_kit.security.providers.repository_identity_provider import RepositoryIdentityProvider
from persistence_kit.security.token_verifiers.memory_jwt_verifier import MemoryJwtVerifier

SECRET = "repository-identity-secret-with-32-chars"
ISSUER = "agenda-tests"
PASSWORD = "clave-de-prueba-1"
NEW_PASSWORD = "otra-clave-segura-2"
EMAIL = "Ana.Perez@Example.org"
USERNAME = "ana.perez@example.org"


class Clock:
    def __init__(self) -> None:
        self.now = time.time()

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _memory_repo() -> MemoryRepository:
    return MemoryRepository(id_getter=_entity_id, unique_indexes={})


def _entity_id(entity):
    return entity.id


def _repos() -> dict:
    users = MemoryRepository(id_getter=_entity_id, unique_indexes={"username": _username, "email": _email})
    tokens = MemoryRepository(id_getter=_entity_id, unique_indexes={"jti": _jti})
    return {"users": users, "refresh_tokens": tokens, "reset_codes": _memory_repo()}


def _username(entity):
    return entity.username


def _email(entity):
    return entity.email


def _jti(entity):
    return entity.jti


def _provider(clock: Clock, repos: dict | None = None, **options) -> RepositoryIdentityProvider:
    return RepositoryIdentityProvider(
        **(repos or _repos()),
        jwt_secret=SECRET,
        jwt_issuer=ISSUER,
        clock=clock,
        **options,
    )


async def _enabled_user(provider: RepositoryIdentityProvider, email: str = EMAIL, roles: tuple[str, ...] = ()) -> str:
    registered = await provider.sign_up_user(email=email, password=PASSWORD, given_name=" Ana ", created_by=" Admin ")
    await provider.set_user_enabled(username=registered.username, enabled=True)
    if roles:
        await provider.assign_user_roles(username=registered.username, roles=roles)
    return registered.username


def _claims(token: str) -> dict:
    return jwt.decode(
        token, SECRET, algorithms=["HS256"], issuer=ISSUER, options={"verify_exp": False, "verify_iat": False}
    )


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.mark.asyncio
async def test_password_hash_uses_scrypt_with_a_random_salt():
    first = hash_password(PASSWORD)
    second = hash_password(PASSWORD)

    assert first.startswith("scrypt$15$8$1$") and first != second
    assert verify_password(PASSWORD, first) and not verify_password("wrong-password", first)
    assert not verify_password(PASSWORD, "pbkdf2$1$2") and not verify_password(PASSWORD, "scrypt$x$8$1$a$b")
    assert needs_rehash(first, ScryptCost(log2_n=14)) and not needs_rehash(first) and needs_rehash("plain")


def test_provider_refuses_a_short_signing_secret(clock):
    with pytest.raises(ValueError):
        RepositoryIdentityProvider(**_repos(), jwt_secret="short", jwt_issuer=ISSUER, clock=clock)


@pytest.mark.asyncio
async def test_sign_up_stores_a_disabled_user_with_a_hashed_password(clock):
    repos = _repos()
    provider = _provider(clock, repos)

    result = await provider.sign_up_user(email=EMAIL, password=PASSWORD, given_name=" Ana ", family_name="  ")
    stored = await repos["users"].get_by_index("username", USERNAME)

    assert result.username == USERNAME and result.user_confirmed is False
    assert stored.enabled is False and stored.given_name == "Ana" and stored.family_name is None
    assert PASSWORD not in stored.password_hash and stored.password_hash.startswith("scrypt$")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("email", "password", "code"),
    [
        ("not-an-email", PASSWORD, "INVALID_EMAIL"),
        ("ana@localhost", PASSWORD, "INVALID_EMAIL"),
        (EMAIL, "short", "INVALID_PASSWORD"),
        (EMAIL, "x" * 513, "INVALID_PASSWORD"),
    ],
)
async def test_sign_up_rejects_bad_emails_and_passwords(clock, email, password, code):
    with pytest.raises(HTTPException) as error:
        await _provider(clock).sign_up_user(email=email, password=password)

    assert error.value.status_code == 400 and error.value.detail["code"] == code


@pytest.mark.asyncio
async def test_sign_up_rejects_a_repeated_email(clock):
    provider = _provider(clock)
    await provider.sign_up_user(email=EMAIL, password=PASSWORD)

    with pytest.raises(HTTPException) as error:
        await provider.sign_up_user(email=USERNAME.upper(), password=PASSWORD)

    assert error.value.status_code == 409


@pytest.mark.asyncio
async def test_login_issues_signed_access_id_and_refresh_tokens(clock):
    provider = _provider(clock, access_ttl_seconds=300)
    await _enabled_user(provider, roles=("Owner", "owner", " "))

    result = await provider.authenticate_user(email=f"  {EMAIL.upper()} ", password=PASSWORD)
    access = _claims(result.access_token)
    identity = _claims(result.id_token)
    refresh = _claims(result.refresh_token)

    assert result.expires_in == 300 and result.token_type == "Bearer"
    assert access["sub"] == USERNAME and access["roles"] == ["owner"] and access["token_use"] == "access"
    assert access["exp"] - access["iat"] == 300
    assert identity["given_name"] == "Ana" and identity["token_use"] == "id"
    assert refresh["token_use"] == "refresh" and refresh["sid"] == access["sid"]
    verifier = MemoryJwtVerifier(secret=SECRET, issuer=ISSUER, accepted_token_use=("access",))
    with pytest.raises(HTTPException):
        verifier.verify(result.refresh_token)


@pytest.mark.asyncio
async def test_login_fails_the_same_way_for_a_wrong_password_and_an_unknown_user(clock):
    provider = _provider(clock)
    await _enabled_user(provider)

    with pytest.raises(HTTPException) as wrong:
        await provider.authenticate_user(email=EMAIL, password="not-the-password")
    with pytest.raises(HTTPException) as unknown:
        await provider.authenticate_user(email="nobody@example.org", password=PASSWORD)
    with pytest.raises(HTTPException) as empty:
        await provider.authenticate_user(email="  ", password=PASSWORD)

    assert wrong.value.status_code == unknown.value.status_code == empty.value.status_code == 401
    assert wrong.value.detail == unknown.value.detail == {"code": "INVALID_CREDENTIALS", "message": "Credenciales inválidas."}


@pytest.mark.asyncio
async def test_disabled_user_cannot_log_in(clock):
    provider = _provider(clock)
    await provider.sign_up_user(email=EMAIL, password=PASSWORD)

    with pytest.raises(HTTPException) as error:
        await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    assert error.value.status_code == 403 and error.value.detail["code"] == "ACCOUNT_DISABLED"


@pytest.mark.asyncio
async def test_repeated_failures_lock_the_account_until_the_wait_passes(clock):
    provider = _provider(clock, lockout_attempts=3, lockout_seconds=600)
    await _enabled_user(provider)

    for _ in range(3):
        with pytest.raises(HTTPException) as failed:
            await provider.authenticate_user(email=EMAIL, password="not-the-password")
        assert failed.value.status_code == 401
    with pytest.raises(HTTPException) as locked:
        await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    assert locked.value.status_code == 429 and locked.value.detail["code"] == "ACCOUNT_LOCKED"
    assert locked.value.headers == {"Retry-After": "600"}
    clock.advance(601)
    assert (await provider.authenticate_user(email=EMAIL, password=PASSWORD)).access_token


@pytest.mark.asyncio
async def test_a_good_login_clears_the_failure_count(clock):
    provider = _provider(clock, lockout_attempts=3)
    await _enabled_user(provider)

    for _ in range(2):
        with pytest.raises(HTTPException):
            await provider.authenticate_user(email=EMAIL, password="not-the-password")
    await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    for _ in range(2):
        with pytest.raises(HTTPException) as failed:
            await provider.authenticate_user(email=EMAIL, password="not-the-password")

    assert failed.value.status_code == 401


@pytest.mark.asyncio
async def test_lockout_can_be_turned_off(clock):
    provider = _provider(clock, lockout_attempts=0)
    await _enabled_user(provider)

    for _ in range(6):
        with pytest.raises(HTTPException):
            await provider.authenticate_user(email=EMAIL, password="not-the-password")

    assert (await provider.authenticate_user(email=EMAIL, password=PASSWORD)).access_token


@pytest.mark.asyncio
async def test_refresh_rotates_the_token_and_keeps_the_session(clock):
    provider = _provider(clock)
    await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    clock.advance(30)
    rotated = await provider.refresh_tokens(refresh_token=login.refresh_token)

    assert rotated.refresh_token != login.refresh_token
    assert _claims(rotated.access_token)["sid"] == _claims(login.access_token)["sid"]
    assert (await provider.refresh_tokens(refresh_token=rotated.refresh_token)).access_token


@pytest.mark.asyncio
async def test_reusing_a_rotated_refresh_token_closes_the_whole_session(clock):
    provider = _provider(clock)
    await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    rotated = await provider.refresh_tokens(refresh_token=login.refresh_token)

    with pytest.raises(HTTPException) as reused:
        await provider.refresh_tokens(refresh_token=login.refresh_token)
    with pytest.raises(HTTPException) as after:
        await provider.refresh_tokens(refresh_token=rotated.refresh_token)

    assert reused.value.status_code == 401 and reused.value.detail["code"] == "REFRESH_TOKEN_REUSED"
    assert after.value.status_code == 401


@pytest.mark.asyncio
async def test_reuse_in_one_session_leaves_other_sessions_open(clock):
    provider = _provider(clock)
    await _enabled_user(provider)
    phone = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    laptop = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    await provider.refresh_tokens(refresh_token=phone.refresh_token)

    with pytest.raises(HTTPException):
        await provider.refresh_tokens(refresh_token=phone.refresh_token)

    assert (await provider.refresh_tokens(refresh_token=laptop.refresh_token)).access_token


@pytest.mark.asyncio
async def test_expired_tokens_are_refused(clock):
    provider = _provider(clock, access_ttl_seconds=60, refresh_ttl_seconds=120)
    await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    clock.advance(61)
    assert await provider.resolve_username_from_access_token(access_token=login.access_token) is None
    with pytest.raises(HTTPException) as expired_access:
        await provider.change_password(access_token=login.access_token, current_password=PASSWORD, new_password=NEW_PASSWORD)
    clock.advance(60)
    with pytest.raises(HTTPException) as expired_refresh:
        await provider.refresh_tokens(refresh_token=login.refresh_token)

    assert expired_access.value.status_code == 401
    assert expired_refresh.value.status_code == 401 and expired_refresh.value.detail["code"] == "INVALID_TOKEN"


@pytest.mark.asyncio
async def test_forged_and_misused_tokens_are_refused(clock):
    provider = _provider(clock)
    await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    forged = jwt.encode({**_claims(login.refresh_token), "jti": uuid4().hex}, SECRET, algorithm="HS256")
    other_key = jwt.encode(_claims(login.refresh_token), "another-secret-with-at-least-32-chars", algorithm="HS256")

    for token in (login.access_token, forged, other_key, "not-a-token"):
        with pytest.raises(HTTPException) as refused:
            await provider.refresh_tokens(refresh_token=token)
        assert refused.value.status_code == 401


@pytest.mark.asyncio
async def test_refresh_is_refused_for_a_disabled_or_deleted_user(clock):
    provider = _provider(clock)
    username = await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    second = await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    await provider.set_user_enabled(username=username, enabled=False)
    with pytest.raises(HTTPException) as disabled:
        await provider.refresh_tokens(refresh_token=login.refresh_token)
    await provider.set_user_enabled(username=username, enabled=True)
    await provider.delete_user(username=username)
    with pytest.raises(HTTPException) as deleted:
        await provider.refresh_tokens(refresh_token=second.refresh_token)

    assert disabled.value.status_code == 401 and disabled.value.detail["code"] == "INVALID_TOKEN"
    assert deleted.value.status_code == 401


@pytest.mark.asyncio
async def test_refresh_after_a_user_is_disabled_without_revocation_is_forbidden(clock):
    repos = _repos()
    provider = _provider(clock, repos)
    await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    stored = await repos["users"].get_by_index("username", USERNAME)
    stored.enabled = False
    await repos["users"].update(stored)

    with pytest.raises(HTTPException) as error:
        await provider.refresh_tokens(refresh_token=login.refresh_token)

    assert error.value.status_code == 403


@pytest.mark.asyncio
async def test_logout_closes_only_that_session(clock):
    provider = _provider(clock)
    await _enabled_user(provider)
    first = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    second = await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    await provider.logout(refresh_token=first.refresh_token)
    await provider.logout(access_token=second.access_token)
    third = await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    for token in (first.refresh_token, second.refresh_token):
        with pytest.raises(HTTPException):
            await provider.refresh_tokens(refresh_token=token)
    assert (await provider.refresh_tokens(refresh_token=third.refresh_token)).access_token
    with pytest.raises(HTTPException) as missing:
        await provider.logout()
    assert missing.value.status_code == 400


@pytest.mark.asyncio
async def test_change_password_needs_the_current_one_and_closes_every_session(clock):
    provider = _provider(clock)
    await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    with pytest.raises(HTTPException) as wrong:
        await provider.change_password(access_token=login.access_token, current_password="nope-nope-nope", new_password=NEW_PASSWORD)
    with pytest.raises(HTTPException) as short:
        await provider.change_password(access_token=login.access_token, current_password=PASSWORD, new_password="short")
    with pytest.raises(HTTPException) as same:
        await provider.change_password(access_token=login.access_token, current_password=PASSWORD, new_password=PASSWORD)
    result = await provider.change_password(access_token=login.access_token, current_password=PASSWORD, new_password=NEW_PASSWORD)

    assert wrong.value.detail["code"] == "INVALID_CURRENT_PASSWORD"
    assert short.value.detail["code"] == same.value.detail["code"] == "INVALID_PASSWORD"
    assert result.message
    with pytest.raises(HTTPException):
        await provider.refresh_tokens(refresh_token=login.refresh_token)
    with pytest.raises(HTTPException):
        await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    assert (await provider.authenticate_user(email=EMAIL, password=NEW_PASSWORD)).access_token


@pytest.mark.asyncio
async def test_change_password_refuses_a_token_of_a_deleted_user(clock):
    provider = _provider(clock)
    username = await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    await provider.delete_user(username=username)

    with pytest.raises(HTTPException) as error:
        await provider.change_password(access_token=login.access_token, current_password=PASSWORD, new_password=NEW_PASSWORD)

    assert error.value.status_code == 401


@pytest.mark.asyncio
async def test_admin_reset_gives_a_temporary_password_and_unlocks(clock):
    provider = _provider(clock, lockout_attempts=2)
    username = await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    for _ in range(2):
        with pytest.raises(HTTPException):
            await provider.authenticate_user(email=EMAIL, password="not-the-password")

    result = await provider.reset_user_password(username=username)

    assert result.temporary_password and len(result.temporary_password) >= 16
    assert result.temporary_password not in result.message
    with pytest.raises(HTTPException):
        await provider.refresh_tokens(refresh_token=login.refresh_token)
    assert (await provider.authenticate_user(email=EMAIL, password=result.temporary_password)).access_token
    with pytest.raises(HTTPException) as missing:
        await provider.reset_user_password(username="nobody@example.org")
    assert missing.value.status_code == 404


@pytest.mark.asyncio
async def test_reset_by_mail_sends_a_code_that_works_once(clock):
    mail = MemoryMailSender()
    repos = _repos()
    provider = _provider(clock, repos, mail_sender=mail, reset_code_ttl_seconds=600)
    await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    result = await provider.request_password_reset_code(login=EMAIL)
    code = mail.sent[0].text.split(": ", 1)[1].split("\n", 1)[0]
    stored = (await repos["reset_codes"].list_by_fields({"username": USERNAME}, limit=None))[0]

    assert code not in result.message and code != stored.code_hash
    assert mail.sent[0].to[0].email == USERNAME and "10 minutos" in mail.sent[0].text
    await provider.confirm_password_reset(username=EMAIL, confirmation_code=code, new_password=NEW_PASSWORD)
    with pytest.raises(HTTPException) as again:
        await provider.confirm_password_reset(username=EMAIL, confirmation_code=code, new_password=PASSWORD)
    with pytest.raises(HTTPException):
        await provider.refresh_tokens(refresh_token=login.refresh_token)
    assert again.value.detail["code"] == "INVALID_RESET_REQUEST"
    assert (await provider.authenticate_user(email=EMAIL, password=NEW_PASSWORD)).access_token


@pytest.mark.asyncio
async def test_reset_by_mail_answers_the_same_for_unknown_users_and_without_mail(clock):
    mail = MemoryMailSender()
    with_mail = _provider(clock, mail_sender=mail)
    without_mail = _provider(clock)
    await _enabled_user(without_mail)

    unknown = await with_mail.request_password_reset_code(login="nobody@example.org")
    silent = await without_mail.request_password_reset_code(login=EMAIL)

    assert unknown.message == silent.message and mail.sent == []


@pytest.mark.asyncio
async def test_reset_code_fails_when_wrong_too_often_or_expired(clock):
    mail = MemoryMailSender()
    provider = _provider(clock, mail_sender=mail, reset_code_ttl_seconds=60)
    await _enabled_user(provider)

    await provider.request_password_reset_code(login=EMAIL)
    code = mail.sent[-1].text.split(": ", 1)[1].split("\n", 1)[0]
    for _ in range(5):
        with pytest.raises(HTTPException):
            await provider.confirm_password_reset(username=EMAIL, confirmation_code="wrong", new_password=NEW_PASSWORD)
    with pytest.raises(HTTPException) as exhausted:
        await provider.confirm_password_reset(username=EMAIL, confirmation_code=code, new_password=NEW_PASSWORD)
    await provider.request_password_reset_code(login=EMAIL)
    fresh = mail.sent[-1].text.split(": ", 1)[1].split("\n", 1)[0]
    with pytest.raises(HTTPException) as short:
        await provider.confirm_password_reset(username=EMAIL, confirmation_code=fresh, new_password="short")
    clock.advance(61)
    with pytest.raises(HTTPException) as expired:
        await provider.confirm_password_reset(username=EMAIL, confirmation_code=fresh, new_password=NEW_PASSWORD)
    with pytest.raises(HTTPException) as unknown:
        await provider.confirm_password_reset(username="nobody@example.org", confirmation_code=fresh, new_password=NEW_PASSWORD)

    assert exhausted.value.detail["code"] == expired.value.detail["code"] == unknown.value.detail["code"] == "INVALID_RESET_REQUEST"
    assert short.value.detail["code"] == "INVALID_PASSWORD"


@pytest.mark.asyncio
async def test_roles_users_and_token_lookups(clock):
    provider = _provider(clock)
    await _enabled_user(provider, roles=("owner",))
    await _enabled_user(provider, email="luis@example.org", roles=("staff", "owner"))
    await provider.sign_up_user(email="zoe@example.org", password=PASSWORD)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    owners = await provider.list_users(page=1, page_size=1, roles=("OWNER",))
    everyone = await provider.list_all_users()
    await provider.ensure_roles_exist(role_codes=("owner",))
    await provider.delete_roles(role_codes=("owner",))

    assert owners.total == 2 and [user.username for user in owners.users] == [USERNAME]
    assert [user.username for user in everyone] == [USERNAME, "luis@example.org", "zoe@example.org"]
    assert [user.roles for user in await provider.list_all_users()] == [(), ("staff",), ()]
    assert await provider.resolve_email_from_access_token(access_token=login.access_token) == USERNAME
    assert await provider.resolve_username_from_access_token(access_token=login.access_token) == USERNAME
    assert await provider.resolve_email_from_access_token(access_token="nope") is None
    with pytest.raises(HTTPException) as missing:
        await provider.assign_user_roles(username="nobody@example.org", roles=("owner",))
    assert missing.value.status_code == 404


@pytest.mark.asyncio
async def test_a_weaker_hash_is_upgraded_on_login(clock):
    repos = _repos()
    weak = _provider(clock, repos, password_cost=ScryptCost(log2_n=10))
    await _enabled_user(weak)
    strong = _provider(clock, repos)

    await strong.authenticate_user(email=EMAIL, password=PASSWORD)
    stored = await repos["users"].get_by_index("username", USERNAME)

    assert stored.password_hash.startswith("scrypt$15$")


@pytest.mark.asyncio
async def test_login_prunes_expired_refresh_tokens(clock):
    repos = _repos()
    provider = _provider(clock, repos, refresh_ttl_seconds=60)
    await _enabled_user(provider)
    await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    clock.advance(61)

    await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    assert len(await repos["refresh_tokens"].list_by_fields({"username": USERNAME}, limit=None)) == 1


@pytest.mark.asyncio
async def test_listing_users_walks_every_page(clock):
    provider = _provider(clock, password_cost=ScryptCost(log2_n=4, r=1))
    for index in range(205):
        await provider.sign_up_user(email=f"user{index:03d}@example.org", password=PASSWORD)

    assert len(await provider.list_all_users()) == 205


def test_registration_is_idempotent_and_covers_the_three_records(monkeypatch):
    for key in (IDENTITY_USER_KEY, IDENTITY_REFRESH_TOKEN_KEY, IDENTITY_RESET_CODE_KEY):
        monkeypatch.delitem(ENTITY_CONFIG, key, raising=False)

    ensure_identity_entities_registered()
    first = dict(ENTITY_CONFIG)
    ensure_identity_entities_registered()

    assert ENTITY_CONFIG[IDENTITY_USER_KEY]["unique"] == {"username": "username", "email": "email"}
    assert ENTITY_CONFIG[IDENTITY_RESET_CODE_KEY]["entity"] is IdentityResetCode
    assert dict(ENTITY_CONFIG) == first


@pytest_asyncio.fixture
async def sqlite_backend(tmp_path, monkeypatch):
    monkeypatch.setenv("REPO_DATABASE", "sqlite")
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "identity.db"))
    for key in (IDENTITY_USER_KEY, IDENTITY_REFRESH_TOKEN_KEY, IDENTITY_RESET_CODE_KEY):
        monkeypatch.delitem(ENTITY_CONFIG, key, raising=False)
    register_identity_entities()
    suffix = uuid4().hex[:8]
    for key in (IDENTITY_USER_KEY, IDENTITY_REFRESH_TOKEN_KEY, IDENTITY_RESET_CODE_KEY):
        config = ENTITY_CONFIG[key]
        monkeypatch.setitem(ENTITY_CONFIG, key, {**config, "collection": f"{config['collection']}_{suffix}"})
    get_engine.cache_clear()
    _repo_cached.cache_clear()
    _init_registry.cache_clear()
    engine = get_engine(Database.SQLITE)
    yield engine
    await engine.dispose()
    get_engine.cache_clear()
    _repo_cached.cache_clear()


def _sqlite_repos() -> dict:
    return {
        "users": get_repo(IDENTITY_USER_KEY),
        "refresh_tokens": get_repo(IDENTITY_REFRESH_TOKEN_KEY),
        "reset_codes": get_repo(IDENTITY_RESET_CODE_KEY),
    }


@pytest.mark.asyncio
async def test_users_and_sessions_survive_a_restart_on_sqlite(sqlite_backend, clock):
    before = _provider(clock, _sqlite_repos())
    await _enabled_user(before, roles=("owner",))
    login = await before.authenticate_user(email=EMAIL, password=PASSWORD)
    _repo_cached.cache_clear()

    after = _provider(clock, _sqlite_repos())
    again = await after.authenticate_user(email=EMAIL, password=PASSWORD)
    rotated = await after.refresh_tokens(refresh_token=login.refresh_token)

    assert _claims(again.access_token)["roles"] == ["owner"]
    with pytest.raises(HTTPException) as reused:
        await after.refresh_tokens(refresh_token=login.refresh_token)
    assert reused.value.detail["code"] == "REFRESH_TOKEN_REUSED"
    with pytest.raises(HTTPException):
        await after.refresh_tokens(refresh_token=rotated.refresh_token)
    users = await after.list_all_users()
    assert [(user.username, user.enabled, user.roles, user.created_by) for user in users] == [
        (USERNAME, True, ("owner",), "admin")
    ]


def _clear_factories():
    from persistence_kit.security import factory

    factory._repository_identity_provider.cache_clear()
    factory._repository_token_verifier.cache_clear()


@pytest.mark.asyncio
async def test_settings_choose_the_repository_provider_and_its_verifier(sqlite_backend):
    from persistence_kit.mail.factory import reset_mail_sender
    from persistence_kit.security.factory import get_identity_provider, get_token_verifier
    from persistence_kit.settings import AuthProvider, PersistenceKitSettings

    _clear_factories()
    reset_mail_sender()
    settings = PersistenceKitSettings(
        auth_provider=AuthProvider.REPOSITORY,
        identity_jwt_secret=SECRET,
        identity_jwt_issuer=ISSUER,
        identity_access_ttl_seconds=120,
        identity_mail_reset_enabled=True,
    )
    provider = get_identity_provider(settings)
    await provider.sign_up_user(email=EMAIL, password=PASSWORD)
    await provider.set_user_enabled(username=USERNAME, enabled=True)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    verifier = get_token_verifier(settings)

    assert isinstance(provider, RepositoryIdentityProvider) and get_identity_provider(settings) is provider
    assert verifier.verify(login.access_token)["sub"] == USERNAME
    with pytest.raises(HTTPException):
        verifier.verify(login.id_token)
    await provider.request_password_reset_code(login=EMAIL)
    from persistence_kit.mail.factory import get_mail_sender

    assert get_mail_sender().sent[-1].to[0].email == USERNAME
    _clear_factories()
    reset_mail_sender()


def test_repository_provider_needs_a_long_secret():
    from persistence_kit.security.factory import get_identity_provider, get_token_verifier
    from persistence_kit.settings import AuthProvider, PersistenceKitSettings

    _clear_factories()
    for secret in (None, "short"):
        settings = PersistenceKitSettings(auth_provider=AuthProvider.REPOSITORY, identity_jwt_secret=secret)
        with pytest.raises(HTTPException) as provider_error:
            get_identity_provider(settings)
        with pytest.raises(HTTPException) as verifier_error:
            get_token_verifier(settings)
        assert provider_error.value.status_code == verifier_error.value.status_code == 500


@pytest.mark.asyncio
async def test_refresh_follows_the_stored_record_over_the_token(clock):
    repos = _repos()
    provider = _provider(clock, repos)
    await _enabled_user(provider)
    first = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    second = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    stored = await repos["refresh_tokens"].get_by_index("jti", _claims(first.refresh_token)["jti"])
    stored.expires_at = clock() - 1
    await repos["refresh_tokens"].update(stored)
    user = await repos["users"].get_by_index("username", USERNAME)
    await repos["users"].delete(user.id)

    with pytest.raises(HTTPException) as expired:
        await provider.refresh_tokens(refresh_token=first.refresh_token)
    with pytest.raises(HTTPException) as orphan:
        await provider.refresh_tokens(refresh_token=second.refresh_token)

    assert expired.value.status_code == orphan.value.status_code == 401


@pytest.mark.asyncio
async def test_a_new_reset_code_replaces_the_previous_one_and_deleting_the_user_clears_it(clock):
    mail = MemoryMailSender()
    repos = _repos()
    provider = _provider(clock, repos, mail_sender=mail)
    username = await _enabled_user(provider)

    await provider.request_password_reset_code(login=EMAIL)
    await provider.request_password_reset_code(login=EMAIL)
    pending = await repos["reset_codes"].list_by_fields({"username": USERNAME}, limit=None)
    await provider.delete_user(username=username)

    assert len(pending) == 1 and len(mail.sent) == 2
    assert await repos["reset_codes"].list_by_fields({"username": USERNAME}, limit=None) == []


async def _closed(provider: RepositoryIdentityProvider, access_token: str) -> HTTPException:
    with pytest.raises(HTTPException) as error:
        await provider.verify_access_token(access_token=access_token)
    return error.value


@pytest.mark.asyncio
async def test_an_open_session_accepts_its_access_token_also_after_a_refresh(clock):
    provider = _provider(clock)
    await _enabled_user(provider, roles=("owner",))
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    rotated = await provider.refresh_tokens(refresh_token=login.refresh_token)

    first = await provider.verify_access_token(access_token=login.access_token)
    second = await provider.verify_access_token(access_token=rotated.access_token)

    assert first["sub"] == second["sub"] == USERNAME and first["roles"] == ["owner"]
    assert first["sid"] == second["sid"]


@pytest.mark.asyncio
async def test_logout_refuses_the_access_tokens_of_that_session_at_once(clock):
    provider = _provider(clock)
    await _enabled_user(provider)
    first = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    second = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    third = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    for login in (first, second, third):
        await provider.verify_access_token(access_token=login.access_token)

    await provider.logout(refresh_token=first.refresh_token)
    await provider.logout(access_token=second.access_token)

    for login in (first, second):
        error = await _closed(provider, login.access_token)
        assert error.status_code == 401
        assert error.detail == {"code": "INVALID_TOKEN", "message": "La sesión ya se cerró."}
    assert (await provider.verify_access_token(access_token=third.access_token))["sub"] == USERNAME


@pytest.mark.asyncio
async def test_password_change_admin_reset_and_reset_by_mail_close_every_open_access_token(clock):
    mail = MemoryMailSender()
    provider = _provider(clock, mail_sender=mail)
    username = await _enabled_user(provider)
    phone = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    laptop = await provider.authenticate_user(email=EMAIL, password=PASSWORD)

    await provider.change_password(access_token=laptop.access_token, current_password=PASSWORD, new_password=NEW_PASSWORD)
    for login in (phone, laptop):
        assert (await _closed(provider, login.access_token)).status_code == 401
    after_change = await provider.authenticate_user(email=EMAIL, password=NEW_PASSWORD)

    reset = await provider.reset_user_password(username=username)
    assert (await _closed(provider, after_change.access_token)).status_code == 401
    after_reset = await provider.authenticate_user(email=EMAIL, password=reset.temporary_password)

    await provider.request_password_reset_code(login=EMAIL)
    code = mail.sent[-1].text.split(": ", 1)[1].split("\n", 1)[0]
    await provider.confirm_password_reset(username=EMAIL, confirmation_code=code, new_password=PASSWORD)
    assert (await _closed(provider, after_reset.access_token)).status_code == 401
    assert await provider.verify_access_token(
        access_token=(await provider.authenticate_user(email=EMAIL, password=PASSWORD)).access_token
    )


@pytest.mark.asyncio
async def test_a_closed_session_cannot_change_the_password(clock):
    provider = _provider(clock)
    await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    await provider.logout(refresh_token=login.refresh_token)

    with pytest.raises(HTTPException) as error:
        await provider.change_password(access_token=login.access_token, current_password=PASSWORD, new_password=NEW_PASSWORD)

    assert error.value.status_code == 401
    assert (await provider.authenticate_user(email=EMAIL, password=PASSWORD)).access_token


@pytest.mark.asyncio
async def test_disabling_deleting_or_reusing_a_refresh_token_closes_the_access_tokens(clock):
    provider = _provider(clock)
    username = await _enabled_user(provider)
    reused = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    await provider.refresh_tokens(refresh_token=reused.refresh_token)
    with pytest.raises(HTTPException):
        await provider.refresh_tokens(refresh_token=reused.refresh_token)
    assert (await _closed(provider, reused.access_token)).status_code == 401

    disabled = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    await provider.verify_access_token(access_token=disabled.access_token)
    await provider.set_user_enabled(username=username, enabled=False)
    assert (await _closed(provider, disabled.access_token)).status_code == 401

    await provider.set_user_enabled(username=username, enabled=True)
    deleted = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    await provider.verify_access_token(access_token=deleted.access_token)
    await provider.delete_user(username=username)
    assert (await _closed(provider, deleted.access_token)).status_code == 401


@pytest.mark.asyncio
async def test_expired_forged_and_sessionless_access_tokens_are_refused(clock):
    provider = _provider(clock)
    await _enabled_user(provider)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    claims = _claims(login.access_token)
    sessionless = jwt.encode({key: value for key, value in claims.items() if key != "sid"}, SECRET, algorithm="HS256")
    stranger = jwt.encode({**claims, "sid": uuid4().hex}, SECRET, algorithm="HS256")
    forged = jwt.encode(claims, "another-secret-that-is-long-enough-32", algorithm="HS256")

    for token in (sessionless, stranger, forged, login.id_token, login.refresh_token):
        assert (await _closed(provider, token)).status_code == 401
    clock.advance(901)
    assert (await _closed(provider, login.access_token)).status_code == 401


@pytest.mark.asyncio
async def test_a_session_closed_elsewhere_is_refused_once_the_short_cache_runs_out(clock):
    repos = _repos()
    here = _provider(clock, repos, session_cache_seconds=30)
    elsewhere = _provider(clock, repos)
    uncached = _provider(clock, repos, session_cache_seconds=0)
    await _enabled_user(here)
    login = await here.authenticate_user(email=EMAIL, password=PASSWORD)
    await here.verify_access_token(access_token=login.access_token)
    await uncached.verify_access_token(access_token=login.access_token)

    await elsewhere.logout(refresh_token=login.refresh_token)

    assert (await _closed(uncached, login.access_token)).status_code == 401
    assert (await here.verify_access_token(access_token=login.access_token))["sub"] == USERNAME
    clock.advance(31)
    assert (await _closed(here, login.access_token)).status_code == 401


def test_the_session_cache_cannot_be_negative(clock):
    with pytest.raises(ValueError):
        _provider(clock, session_cache_seconds=-1)


@pytest.mark.asyncio
async def test_the_session_cache_stays_small(clock, monkeypatch):
    import persistence_kit.security.providers.repository_identity_provider as module

    monkeypatch.setattr(module, "MAX_CACHED_SESSIONS", 2)
    provider = _provider(clock, session_cache_seconds=10)
    await _enabled_user(provider)
    logins = [await provider.authenticate_user(email=EMAIL, password=PASSWORD) for _ in range(4)]

    await provider.verify_access_token(access_token=logins[0].access_token)
    clock.advance(11)
    await provider.verify_access_token(access_token=logins[1].access_token)
    await provider.verify_access_token(access_token=logins[2].access_token)
    first_round = dict(provider._open_sessions)
    await provider.verify_access_token(access_token=logins[3].access_token)

    assert len(first_round) == 2 and _claims(logins[0].access_token)["sid"] not in first_round
    assert list(provider._open_sessions) == [_claims(logins[3].access_token)["sid"]]


@pytest.mark.asyncio
async def test_settings_build_a_session_verifier_that_sees_logout_on_sqlite(sqlite_backend):
    from persistence_kit.security import get_session_verifier
    from persistence_kit.security.factory import get_identity_provider
    from persistence_kit.security.token_verifiers import RepositorySessionVerifier
    from persistence_kit.settings import AuthProvider, PersistenceKitSettings

    _clear_factories()
    settings = PersistenceKitSettings(
        auth_provider=AuthProvider.REPOSITORY,
        identity_jwt_secret=SECRET,
        identity_jwt_issuer=ISSUER,
        identity_session_cache_seconds=60,
    )
    provider = get_identity_provider(settings)
    await provider.sign_up_user(email=EMAIL, password=PASSWORD)
    await provider.set_user_enabled(username=USERNAME, enabled=True)
    login = await provider.authenticate_user(email=EMAIL, password=PASSWORD)
    verifier = get_session_verifier(settings)

    assert isinstance(verifier, RepositorySessionVerifier)
    assert (await verifier.verify(login.access_token))["sub"] == USERNAME
    await provider.logout(refresh_token=login.refresh_token)
    with pytest.raises(HTTPException) as closed:
        await get_session_verifier(settings).verify(login.access_token)
    assert closed.value.status_code == 401
    _clear_factories()


@pytest.mark.asyncio
async def test_other_providers_get_a_stateless_session_verifier():
    from persistence_kit.security import StatelessSessionVerifier, get_session_verifier
    from persistence_kit.security.factory import get_identity_provider
    from persistence_kit.settings import AuthProvider, PersistenceKitSettings

    settings = PersistenceKitSettings(auth_provider=AuthProvider.MEMORY, memory_seed_role_codes=("admin",))
    provider = get_identity_provider(settings)
    login = await provider.authenticate_user(email="admin.seed@example.com", password=settings.memory_seed_user_password)
    verifier = get_session_verifier(settings)

    assert isinstance(verifier, StatelessSessionVerifier)
    assert (await verifier.verify(login.access_token))["email"] == "admin.seed@example.com"
    with pytest.raises(HTTPException):
        await verifier.verify("not-a-token")
