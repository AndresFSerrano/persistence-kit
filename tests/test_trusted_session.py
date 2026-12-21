import time
from operator import attrgetter

import pytest
from fastapi import HTTPException

from persistence_kit.cache.memory import InMemoryTTLCache
from persistence_kit.repository.memory_repo.memory_repo import MemoryRepository
from persistence_kit.security import SessionOrigin, TrustedSessionOpener
from persistence_kit.security.providers.memory_security_provider import MemorySecurityProvider
from persistence_kit.security.providers.repository_identity_provider import RepositoryIdentityProvider
from persistence_kit.security.providers.second_factor_identity_provider import SecondFactorIdentityProvider
from persistence_kit.security.token_verifiers.memory_jwt_verifier import MemoryJwtVerifier

SECRET = "repository-identity-secret-with-32-chars"
SEALING_SECRET = "second-factor-secret-with-at-least-32-chars"
ISSUER = "kit-tests"
PASSWORD = "clave-de-prueba-1"
EMAIL = "Ana.Perez@Example.org"
USERNAME = "ana.perez@example.org"
LONGEST = 30 * 86_400
TABLET = SessionOrigin("tablet", "Chrome en Android", "Medellín, Antioquia, Colombia")
CLASSROOM = SessionOrigin("tablet", "Safari en iPad")


class Clock:
    def __init__(self) -> None:
        self.now = time.time()

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _repo(*unique: str) -> MemoryRepository:
    return MemoryRepository(id_getter=attrgetter("id"), unique_indexes={name: attrgetter(name) for name in unique})


def _parts(clock: Clock, **options) -> dict:
    parts = {
        "users": _repo("username", "email"),
        "refresh_tokens": _repo("jti"),
        "reset_codes": _repo(),
        "sessions": _repo("session_id"),
        "cache": InMemoryTTLCache(),
        "jwt_secret": SECRET,
        "jwt_issuer": ISSUER,
        "session_cache_seconds": 0,
        "sessions_per_kind": 1,
        "session_max_seconds": LONGEST,
        "lockout_attempts": 2,
        "lockout_seconds": 600,
        "clock": clock,
    }
    return {**parts, **options}


def _provider(clock: Clock, **options) -> RepositoryIdentityProvider:
    return RepositoryIdentityProvider(**_parts(clock, **options))


def _second_factor(clock: Clock) -> SecondFactorIdentityProvider:
    return SecondFactorIdentityProvider(
        **_parts(clock),
        second_factors=_repo("username"),
        trusted_devices=_repo("token_digest"),
        sealing_secret=SEALING_SECRET,
        second_factor_issuer="Pruebas",
    )


async def _user(provider, email: str = EMAIL, enabled: bool = True) -> str:
    created = await provider.sign_up_user(email=email, password=PASSWORD)
    await provider.set_user_enabled(username=created.username, enabled=enabled)
    return created.username


async def _refused(call) -> HTTPException:
    with pytest.raises(HTTPException) as raised:
        await call
    return raised.value


def _code(error: HTTPException) -> tuple[int, str]:
    return error.status_code, error.detail["code"]


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.mark.asyncio
async def test_it_opens_a_session_that_the_verifier_accepts_and_that_renews(clock):
    provider = _provider(clock)
    await _user(provider)

    opened = await provider.open_trusted_session(username=" Ana.Perez@Example.org ", origin=TABLET)
    verifier = MemoryJwtVerifier(secret=SECRET, issuer=ISSUER, accepted_token_use=("access",))
    claims = verifier.verify(opened.access_token)
    checked = await provider.verify_access_token(access_token=opened.access_token)
    renewed = await provider.refresh_tokens(refresh_token=opened.refresh_token)
    user = await provider._user(USERNAME)

    assert opened.token_type == "Bearer" and opened.expires_in == 900
    assert claims["sub"] == USERNAME and checked["sid"] == claims["sid"]
    assert renewed.access_token and renewed.refresh_token != opened.refresh_token
    assert [session.device for session in await provider.list_sessions(username=USERNAME)] == [TABLET.device]
    assert user.last_login_at == clock.now


@pytest.mark.asyncio
async def test_without_an_origin_it_opens_an_untracked_session(clock):
    provider = _provider(clock)
    await _user(provider)

    opened = await provider.open_trusted_session(username=USERNAME)

    assert await provider.verify_access_token(access_token=opened.access_token)
    assert await provider.list_sessions(username=USERNAME) == ()


@pytest.mark.asyncio
async def test_an_unknown_user_gets_the_same_answer_as_a_login(clock):
    provider = _provider(clock)
    await _user(provider)

    trusted = await _refused(provider.open_trusted_session(username="nadie@example.org"))
    login = await _refused(provider.authenticate_user(email="nadie@example.org", password=PASSWORD))

    assert _code(trusted) == _code(login) == (401, "INVALID_CREDENTIALS")
    assert trusted.detail == login.detail


@pytest.mark.asyncio
async def test_a_disabled_user_is_refused_like_a_login(clock):
    provider = _provider(clock)
    await _user(provider, enabled=False)

    trusted = await _refused(provider.open_trusted_session(username=USERNAME))
    login = await _refused(provider.authenticate_user(email=EMAIL, password=PASSWORD))

    assert _code(trusted) == _code(login) == (403, "ACCOUNT_DISABLED")


@pytest.mark.asyncio
async def test_a_locked_user_is_refused_until_the_wait_passes(clock):
    provider = _provider(clock)
    await _user(provider)
    for _ in range(2):
        await _refused(provider.authenticate_user(email=EMAIL, password="otra-clave-mala"))

    locked = await _refused(provider.open_trusted_session(username=USERNAME))
    clock.advance(601)
    opened = await provider.open_trusted_session(username=USERNAME)

    assert _code(locked) == (429, "ACCOUNT_LOCKED") and locked.headers == {"Retry-After": "600"}
    assert opened.access_token


@pytest.mark.asyncio
async def test_the_limit_of_sessions_applies_as_in_a_login(clock):
    provider = _provider(clock)
    await _user(provider)
    await provider.open_trusted_session(username=USERNAME, origin=TABLET)
    clock.advance(60)

    trusted = await _refused(provider.open_trusted_session(username=USERNAME, origin=CLASSROOM))
    login = await _refused(provider.authenticate_user(email=EMAIL, password=PASSWORD, origin=CLASSROOM))

    assert _code(trusted) == _code(login) == (403, "SESSION_REPLACEMENT_REQUIRED")
    assert [session.device for session in await provider.list_sessions(username=USERNAME)] == [TABLET.device]


@pytest.mark.asyncio
async def test_the_session_ends_at_the_longest_time_however_much_it_is_used(clock):
    provider = _provider(clock)
    await _user(provider)
    opened = await provider.open_trusted_session(username=USERNAME, origin=TABLET)

    sessions = await provider.list_sessions(username=USERNAME)
    clock.advance(LONGEST + 1)
    ended = await _refused(provider.refresh_tokens(refresh_token=opened.refresh_token))

    assert sessions[0].ends_at == pytest.approx(sessions[0].started_at + LONGEST)
    assert _code(ended)[0] == 401


@pytest.mark.asyncio
async def test_it_never_skips_the_second_factor(clock):
    provider = _second_factor(clock)
    await _user(provider)

    refused = await _refused(provider.open_trusted_session(username=USERNAME, origin=TABLET))

    assert _code(refused) == (403, "SECOND_FACTOR_REQUIRED")
    assert await provider.list_sessions(username=USERNAME) == ()
    assert (await provider._user(USERNAME)).last_login_at != clock.now


def test_only_the_repository_providers_open_trusted_sessions(clock):
    assert isinstance(_provider(clock), TrustedSessionOpener)
    assert isinstance(_second_factor(clock), TrustedSessionOpener)
    assert not isinstance(MemorySecurityProvider(jwt_secret=SECRET, jwt_issuer=ISSUER), TrustedSessionOpener)
