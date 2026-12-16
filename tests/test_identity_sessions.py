import asyncio
import time
from operator import attrgetter
from uuid import uuid4

import jwt
import pytest
import pytest_asyncio
from fastapi import HTTPException

import persistence_kit.security.factory as factory
from persistence_kit import Database
from persistence_kit.cache.memory import InMemoryTTLCache
from persistence_kit.mail.memory import MemoryMailSender
from persistence_kit.mail.message import MailMessage
from persistence_kit.repository.memory_repo.memory_repo import MemoryRepository
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine
from persistence_kit.repository_factory.factory.repository_factory import _init_registry, _repo_cached
from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG
from persistence_kit.security import SessionOrigin, SessionProvider, get_identity_provider, get_session_verifier
from persistence_kit.security.identity_records import (
    IDENTITY_REFRESH_TOKEN_KEY,
    IDENTITY_RESET_CODE_KEY,
    IDENTITY_SECOND_FACTOR_KEY,
    IDENTITY_SESSION_KEY,
    IDENTITY_TRUSTED_DEVICE_KEY,
    IDENTITY_USER_KEY,
    ensure_identity_entities_registered,
    ensure_second_factor_entities_registered,
    ensure_session_entities_registered,
)
from persistence_kit.security.providers.memory_security_provider import MemorySecurityProvider
from persistence_kit.security.providers.repository_identity_provider import RepositoryIdentityProvider
from persistence_kit.security.providers.second_factor_identity_provider import SecondFactorIdentityProvider
from persistence_kit.security.registration import SecondFactorStep
from persistence_kit.security.totp import current_step, totp_code
from persistence_kit.settings import AuthProvider, PersistenceKitSettings

SECRET = "repository-identity-secret-with-32-chars"
SEALING_SECRET = "second-factor-secret-with-at-least-32-chars"
PASSWORD = "clave-de-prueba-1"
NEW_PASSWORD = "otra-clave-segura-2"
EMAIL = "ana.perez@example.org"
DAY = 86_400
IDLE = 14 * DAY
LONGEST = 30 * DAY
OFFICE = SessionOrigin("computer", "Chrome en Windows", "Medellín, Antioquia, Colombia")
HOME = SessionOrigin("computer", "Safari en Mac")
PHONE = SessionOrigin("phone", "Safari en iPhone")
CLOSED = (401, "INVALID_TOKEN")
EXPIRED = (401, "SECOND_FACTOR_EXPIRED")


class Clock:
    def __init__(self) -> None:
        self.now = time.time()

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class SlowRepository(MemoryRepository):
    async def list_by_fields(self, *args, **options):
        found = list(await super().list_by_fields(*args, **options))
        await asyncio.sleep(0.05)
        return found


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
        "jwt_issuer": "kit-tests",
        "session_cache_seconds": 0,
        "sessions_per_kind": 1,
        "session_max_seconds": LONGEST,
        "clock": clock,
    }
    return {**parts, **options}


def _provider(clock: Clock, **options) -> RepositoryIdentityProvider:
    return RepositoryIdentityProvider(**_parts(clock, **options))


def _second_factor(clock: Clock, **options) -> SecondFactorIdentityProvider:
    return SecondFactorIdentityProvider(
        **_parts(clock, **options),
        second_factors=_repo("username"),
        trusted_devices=_repo("token_digest"),
        sealing_secret=SEALING_SECRET,
        second_factor_issuer="Pruebas",
    )


async def _user(provider, email: str = EMAIL) -> str:
    created = await provider.sign_up_user(email=email, password=PASSWORD)
    await provider.set_user_enabled(username=created.username, enabled=True)
    return created.username


async def _login(provider, origin: SessionOrigin | None, session_token: str | None = None, email: str = EMAIL):
    return await provider.start_login(email=email, password=PASSWORD, origin=origin, session_token=session_token)


async def _opened(provider, origin: SessionOrigin | None, email: str = EMAIL):
    started = await _login(provider, origin, email=email)
    assert started.login is not None
    return started.login


async def _refused(call) -> tuple[int, str]:
    with pytest.raises(HTTPException) as raised:
        await call
    return raised.value.status_code, raised.value.detail["code"]


async def _alive(provider, login) -> bool:
    try:
        await provider.verify_access_token(access_token=login.access_token)
    except HTTPException:
        return False
    return True


async def _devices(provider, username: str = EMAIL) -> list[str]:
    return [session.device for session in await provider.list_sessions(username=username)]


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.mark.asyncio
async def test_a_second_computer_asks_before_closing_the_first_one(clock):
    provider = _provider(clock)
    await _user(provider)
    phone = await _opened(provider, PHONE)
    clock.advance(60)
    office = await _opened(provider, OFFICE)
    clock.advance(60)

    asked = await _login(provider, HOME)
    waiting = await _alive(provider, office)
    done = await provider.replace_session(challenge_token=asked.challenge.token)

    assert asked.login is None and asked.challenge.step is SecondFactorStep.SESSION
    assert asked.challenge.replacement.origin == HOME
    assert asked.challenge.replacement.closing.device == OFFICE.device
    assert asked.challenge.replacement.closing.place == OFFICE.place
    assert [session.device for session in asked.challenge.replacement.staying] == [PHONE.device]
    assert waiting
    assert [await _alive(provider, login) for login in (phone, office, done.login)] == [True, False, True]
    assert await _refused(provider.refresh_tokens(refresh_token=office.refresh_token)) == CLOSED
    assert await _devices(provider) == [HOME.device, PHONE.device]


@pytest.mark.asyncio
async def test_the_confirmation_serves_once_and_dies_with_its_time_and_with_the_password(clock):
    provider = _provider(clock)
    username = await _user(provider)
    await _opened(provider, OFFICE)
    used, old, other = [(await _login(provider, HOME)).challenge.token for _ in range(3)]
    entered = await provider.replace_session(challenge_token=used)

    assert await _refused(provider.replace_session(challenge_token=used)) == EXPIRED
    assert await _refused(provider.replace_session(challenge_token=entered.login.access_token)) == EXPIRED
    clock.advance(601)
    assert await _refused(provider.replace_session(challenge_token=old)) == EXPIRED
    fresh = (await _login(provider, HOME)).challenge.token
    await provider.reset_user_password(username=username)
    assert await _refused(provider.replace_session(challenge_token=fresh)) == EXPIRED
    assert other != old


@pytest.mark.asyncio
async def test_it_enters_the_same_when_the_other_session_had_already_closed(clock):
    provider = _provider(clock)
    await _user(provider)
    office = await _opened(provider, OFFICE)
    asked = await _login(provider, HOME)
    await provider.logout(refresh_token=office.refresh_token)

    done = await provider.replace_session(challenge_token=asked.challenge.token)

    assert await _alive(provider, done.login) and await _devices(provider) == [HOME.device]


@pytest.mark.asyncio
async def test_the_same_browser_takes_the_place_of_its_own_session_without_asking(clock):
    provider = _provider(clock)
    await _user(provider)
    await _user(provider, "otra@example.org")
    first = await _opened(provider, OFFICE)
    foreign = await _opened(provider, OFFICE, "otra@example.org")

    again = await _login(provider, OFFICE, first.refresh_token)
    asked = await _login(provider, OFFICE, foreign.refresh_token)

    assert again.login is not None and not await _alive(provider, first)
    assert asked.challenge.step is SecondFactorStep.SESSION and await _alive(provider, foreign)
    assert await _devices(provider) == [OFFICE.device]


@pytest.mark.asyncio
async def test_logins_at_once_never_leave_more_sessions_than_the_limit(clock):
    provider = _provider(clock, sessions=SlowRepository(attrgetter("id"), {"session_id": attrgetter("session_id")}))
    await _user(provider)

    started = await asyncio.gather(*(_login(provider, OFFICE) for _ in range(6)))
    opened = [start.login for start in started if start.login is not None]

    assert len(opened) > 1
    assert [await _alive(provider, login) for login in opened].count(True) == 1
    assert len(await provider.list_sessions(username=EMAIL)) == 1


@pytest.mark.asyncio
async def test_the_idlest_session_is_the_one_to_close(clock):
    provider = _provider(clock, sessions_per_kind=2)
    await _user(provider)
    office = await _opened(provider, OFFICE)
    clock.advance(60)
    await _opened(provider, HOME)
    clock.advance(60)
    await provider.refresh_tokens(refresh_token=office.refresh_token)

    asked = await _login(provider, SessionOrigin("computer", "Edge en Windows"))

    assert asked.challenge.replacement.closing.device == HOME.device
    assert [session.device for session in asked.challenge.replacement.staying] == [OFFICE.device]


@pytest.mark.asyncio
async def test_a_session_ends_thirty_days_after_it_opened_however_much_it_is_used(clock):
    provider = _provider(clock, refresh_ttl_seconds=IDLE)
    await _user(provider)
    login, opened_at = await _opened(provider, OFFICE), clock.now
    expirations = []
    for _ in range(3):
        clock.advance(9 * DAY)
        login = await provider.refresh_tokens(refresh_token=login.refresh_token)
        claims = jwt.decode(login.refresh_token, options={"verify_signature": False})
        expirations.append(round((claims["exp"] - opened_at) / DAY))
    session = (await provider.list_sessions(username=EMAIL))[0]
    clock.advance(3 * DAY - 60)
    last = await provider.refresh_tokens(refresh_token=login.refresh_token)
    alive = await _alive(provider, last)
    clock.advance(61)

    assert expirations == [23, 30, 30]
    assert session.last_used_at == pytest.approx(opened_at + 27 * DAY)
    assert session.ends_at == pytest.approx(opened_at + LONGEST)
    assert alive and not await _alive(provider, last)
    assert await _refused(provider.refresh_tokens(refresh_token=last.refresh_token)) == CLOSED
    assert await _devices(provider) == []


@pytest.mark.asyncio
async def test_a_session_left_unused_frees_its_place(clock):
    provider = _provider(clock, refresh_ttl_seconds=IDLE)
    await _user(provider)
    await _opened(provider, OFFICE)
    clock.advance(IDLE + 1)

    again = await _login(provider, HOME)

    assert again.login is not None and await _devices(provider) == [HOME.device]


@pytest.mark.asyncio
async def test_each_person_only_closes_their_own_sessions(clock):
    provider = _provider(clock)
    await _user(provider)
    other = await _user(provider, "otra@example.org")
    login = await _opened(provider, OFFICE)
    session_id = (await provider.list_sessions(username=f" {EMAIL.upper()} "))[0].session_id

    foreign = await provider.close_session(username=other, session_id=session_id)
    still = await _alive(provider, login)
    closed = await provider.close_session(username=EMAIL, session_id=session_id)
    repeated = await provider.close_session(username=EMAIL, session_id=session_id)

    assert (foreign, still, closed, repeated) == (False, True, True, False)
    assert not await _alive(provider, login)


@pytest.mark.asyncio
async def test_a_renewal_that_crosses_the_closing_does_not_keep_the_session_open(clock):
    provider = _provider(clock)
    await _user(provider)
    login = await _opened(provider, OFFICE)
    session_id = (await provider.list_sessions(username=EMAIL))[0].session_id
    add = provider._refresh_tokens.add

    async def close_while_renewing(token) -> None:
        await provider.close_session(username=EMAIL, session_id=session_id)
        await add(token)

    provider._refresh_tokens.add = close_while_renewing
    refused = await _refused(provider.refresh_tokens(refresh_token=login.refresh_token))
    provider._refresh_tokens.add = add

    assert refused == CLOSED and not await _alive(provider, login)
    assert await _devices(provider) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["logout", "disable", "delete", "reset", "change", "reuse"])
async def test_every_way_of_closing_forgets_the_record(clock, ending):
    sessions = _repo("session_id")
    provider = _provider(clock, sessions=sessions)
    username = await _user(provider)
    login = await _opened(provider, OFFICE)
    if ending == "logout":
        await provider.logout(access_token=login.access_token)
    elif ending == "disable":
        await provider.set_user_enabled(username=username, enabled=False)
    elif ending == "delete":
        await provider.delete_user(username=username)
    elif ending == "reset":
        await provider.reset_user_password(username=username)
    elif ending == "change":
        await provider.change_password(
            access_token=login.access_token, current_password=PASSWORD, new_password=NEW_PASSWORD
        )
    else:
        await provider.refresh_tokens(refresh_token=login.refresh_token)
        await _refused(provider.refresh_tokens(refresh_token=login.refresh_token))

    assert await sessions.count() == 0 and not await _alive(provider, login)


@pytest.mark.asyncio
async def test_changing_the_own_password_leaves_only_the_new_session_with_its_origin(clock):
    provider = _provider(clock)
    await _user(provider)
    phone, login = await _opened(provider, PHONE), await _opened(provider, OFFICE)

    done = await provider.change_own_password(
        access_token=login.access_token, current_password=PASSWORD, new_password=NEW_PASSWORD, origin=OFFICE
    )

    assert [await _alive(provider, found) for found in (phone, login, done.login)] == [False, False, True]
    assert await _devices(provider) == [OFFICE.device]


@pytest.mark.asyncio
async def test_sessions_without_an_origin_work_as_before_and_do_not_count(clock):
    provider = _provider(clock)
    await _user(provider)
    old = [await provider.authenticate_user(email=EMAIL, password=PASSWORD) for _ in range(3)]

    entered = await _login(provider, OFFICE)
    renewed = await provider.refresh_tokens(refresh_token=old[0].refresh_token)

    assert entered.login is not None
    assert [await _alive(provider, login) for login in (renewed, *old[1:])] == [True] * 3
    assert await _devices(provider) == [OFFICE.device]


@pytest.mark.asyncio
async def test_a_provider_without_sessions_ignores_the_origin(clock):
    provider = _provider(clock, sessions=None, cache=None, sessions_per_kind=0, session_max_seconds=0)
    await _user(provider)
    logins = [await _opened(provider, OFFICE) for _ in range(2)]

    assert [await _alive(provider, login) for login in logins] == [True, True]
    assert await provider.list_sessions(username=EMAIL) == ()


@pytest.mark.asyncio
async def test_without_a_limit_the_sessions_are_listed_and_none_is_closed(clock):
    provider = _provider(clock, sessions_per_kind=0)
    await _user(provider)
    logins = [await _opened(provider, origin) for origin in (OFFICE, HOME)]

    assert [await _alive(provider, login) for login in logins] == [True, True]
    assert sorted(await _devices(provider)) == sorted([OFFICE.device, HOME.device])


@pytest.mark.asyncio
async def test_the_short_call_refuses_to_open_over_the_limit(clock):
    provider = _provider(clock)
    await _user(provider)
    await provider.authenticate_user(email=EMAIL, password=PASSWORD, origin=OFFICE)

    assert await _refused(provider.authenticate_user(email=EMAIL, password=PASSWORD, origin=HOME)) == (
        403,
        "SESSION_REPLACEMENT_REQUIRED",
    )


async def _enrolled(provider, clock: Clock, origin: SessionOrigin) -> str:
    token = (await _login(provider, origin)).challenge.token
    secret = (await provider.start_enrollment(challenge_token=token)).secret
    await provider.confirm_enrollment(challenge_token=token, code=totp_code(secret, current_step(clock.now)))
    clock.advance(60)
    return secret


@pytest.mark.asyncio
async def test_the_limit_shows_up_only_after_the_code_and_then_remembers_the_device(clock):
    provider = _second_factor(clock)
    await _user(provider)
    secret = await _enrolled(provider, clock, OFFICE)

    started = await _login(provider, HOME)
    code = totp_code(secret, current_step(clock.now))
    asked = await provider.complete_login(challenge_token=started.challenge.token, code=code, trust_device=True)
    early = await _refused(provider.replace_session(challenge_token=started.challenge.token))
    done = await provider.replace_session(challenge_token=asked.challenge.token)
    trusted = await provider.start_login(
        email=EMAIL, password=PASSWORD, device_token=done.device_token, origin=PHONE
    )

    assert started.challenge.step is SecondFactorStep.VERIFY and started.challenge.replacement is None
    assert asked.login is None and asked.device_token is None
    assert asked.challenge.replacement.closing.device == OFFICE.device
    assert early == EXPIRED
    assert await _alive(provider, done.login) and done.device_token and trusted.login is not None


@pytest.mark.asyncio
async def test_a_trusted_device_also_asks_when_the_limit_is_full(clock):
    provider = _second_factor(clock)
    await _user(provider)
    secret = await _enrolled(provider, clock, PHONE)
    started = await _login(provider, HOME)
    entered = await provider.complete_login(
        challenge_token=started.challenge.token, code=totp_code(secret, current_step(clock.now)), trust_device=True
    )

    asked = await provider.start_login(
        email=EMAIL, password=PASSWORD, device_token=entered.device_token, origin=OFFICE
    )

    assert entered.login is not None and asked.challenge.step is SecondFactorStep.SESSION


@pytest.mark.asyncio
async def test_linking_the_app_closes_the_other_session_without_asking(clock):
    provider = _second_factor(clock)
    await _user(provider)
    first, second = [(await _login(provider, origin)).challenge.token for origin in (OFFICE, HOME)]
    secrets = [(await provider.start_enrollment(challenge_token=token)).secret for token in (first, second)]
    code = totp_code(secrets[0], current_step(clock.now))
    linked = await provider.confirm_enrollment(challenge_token=first, code=code)
    await provider._second_factors.delete((await provider._factor(EMAIL)).id)
    clock.advance(60)

    code = totp_code(secrets[1], current_step(clock.now))
    relinked = await provider.confirm_enrollment(challenge_token=second, code=code)

    assert relinked.challenge is None and relinked.recovery_codes
    assert [await _alive(provider, done.login) for done in (linked, relinked)] == [False, True]


@pytest.mark.asyncio
async def test_a_reset_second_factor_kills_the_confirmation_in_flight(clock):
    provider = _second_factor(clock)
    username = await _user(provider)
    secret = await _enrolled(provider, clock, OFFICE)
    started = await _login(provider, HOME)
    asked = await provider.complete_login(
        challenge_token=started.challenge.token, code=totp_code(secret, current_step(clock.now))
    )
    await provider.reset_second_factor(username=username)

    assert await _refused(provider.replace_session(challenge_token=asked.challenge.token)) == EXPIRED


@pytest.mark.asyncio
async def test_a_lost_cache_asks_to_start_the_login_again(clock):
    cache = InMemoryTTLCache()
    provider = _second_factor(clock, cache=cache)
    await _user(provider)
    token = (await _login(provider, OFFICE)).challenge.token
    await cache.clear()

    assert await _refused(provider.start_enrollment(challenge_token=token)) == EXPIRED


def _composed(email: str, code: str, minutes: int) -> MailMessage:
    return MailMessage(subject=f"{code[:3]} {code[3:]}", to=email, text=f"Vigencia: {minutes} minutos")


def _resetting(clock: Clock, **options) -> tuple[RepositoryIdentityProvider, MemoryMailSender]:
    mail = MemoryMailSender()
    return _provider(clock, mail_sender=mail, reset_code_digits=6, reset_mail=_composed, **options), mail


@pytest.mark.asyncio
async def test_a_numeric_code_goes_in_the_message_of_the_app_and_is_taken_with_spaces(clock):
    codes = _repo()
    provider, mail = _resetting(clock, reset_codes=codes)
    await _user(provider)
    login = await _opened(provider, OFFICE)
    await provider.request_password_reset_code(login=EMAIL)
    stored, message = (await codes.list())[0], mail.sent[0]
    shown = message.subject

    short = await _refused(
        provider.confirm_password_reset(username=EMAIL, confirmation_code=shown, new_password="corta")
    )
    await provider.confirm_password_reset(username=EMAIL, confirmation_code=f" {shown} ", new_password=NEW_PASSWORD)

    assert len(shown.replace(" ", "")) == 6 and shown.replace(" ", "").isdigit()
    assert message.text == "Vigencia: 15 minutos"
    assert shown.replace(" ", "") not in repr(stored)
    assert short == (400, "INVALID_PASSWORD")
    assert not await _alive(provider, login) and await _devices(provider) == []


@pytest.mark.asyncio
async def test_five_guesses_at_once_spend_the_numeric_code(clock):
    provider, mail = _resetting(clock)
    await _user(provider)
    await provider.request_password_reset_code(login=EMAIL)
    right = mail.sent[0].subject
    wrong = "".join(str((int(digit) + 1) % 10) for digit in right.replace(" ", ""))

    def confirm(code: str):
        return provider.confirm_password_reset(username=EMAIL, confirmation_code=code, new_password=NEW_PASSWORD)

    refused = await asyncio.gather(*(_refused(confirm(wrong)) for _ in range(5)))
    spent = await _refused(confirm(right))
    await provider.request_password_reset_code(login=EMAIL)
    await confirm(mail.sent[1].subject)

    assert {*refused, spent} == {(400, "INVALID_RESET_REQUEST")}


@pytest.mark.asyncio
async def test_a_numeric_code_expires(clock):
    provider, mail = _resetting(clock)
    await _user(provider)
    await provider.request_password_reset_code(login=EMAIL)
    clock.advance(901)

    assert await _refused(
        provider.confirm_password_reset(
            username=EMAIL, confirmation_code=mail.sent[0].subject, new_password=NEW_PASSWORD
        )
    ) == (400, "INVALID_RESET_REQUEST")


def test_the_options_are_checked(clock):
    with pytest.raises(ValueError, match="reset code"):
        _provider(clock, reset_code_digits=4)
    with pytest.raises(ValueError, match="limit of sessions"):
        _provider(clock, sessions=None)
    with pytest.raises(ValueError, match="IDENTITY_RESET_CODE_DIGITS"):
        PersistenceKitSettings(identity_reset_code_digits=5)
    settings = PersistenceKitSettings()
    assert (
        settings.identity_reset_code_digits,
        settings.identity_sessions_per_kind,
        settings.identity_session_max_seconds,
    ) == (0, 0, 0)


def test_only_the_providers_with_sessions_say_so(clock):
    assert isinstance(_provider(clock), SessionProvider) and isinstance(_second_factor(clock), SessionProvider)
    assert not isinstance(MemorySecurityProvider(jwt_secret=SECRET, jwt_issuer="kit-tests"), SessionProvider)


@pytest_asyncio.fixture
async def sqlite_backend(tmp_path, monkeypatch):
    monkeypatch.setenv("REPO_DATABASE", Database.SQLITE.value)
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "identity.db"))
    monkeypatch.setitem(ENTITY_CONFIG, IDENTITY_SESSION_KEY, None)
    del ENTITY_CONFIG[IDENTITY_SESSION_KEY]
    ensure_identity_entities_registered()
    ensure_second_factor_entities_registered()
    ensure_session_entities_registered()
    suffix = uuid4().hex[:8]
    keys = (
        IDENTITY_USER_KEY,
        IDENTITY_REFRESH_TOKEN_KEY,
        IDENTITY_RESET_CODE_KEY,
        IDENTITY_SECOND_FACTOR_KEY,
        IDENTITY_TRUSTED_DEVICE_KEY,
        IDENTITY_SESSION_KEY,
    )
    for key in keys:
        config = ENTITY_CONFIG[key]
        monkeypatch.setitem(ENTITY_CONFIG, key, {**config, "collection": f"{config['collection']}_{suffix}"})
    cached = (
        get_engine,
        _repo_cached,
        _init_registry,
        factory._repository_identity_provider,
        factory._second_factor_identity_provider,
    )
    for function in cached:
        function.cache_clear()
    engine = get_engine(Database.SQLITE)
    yield
    await engine.dispose()
    for function in cached:
        function.cache_clear()


def _settings(**changes) -> PersistenceKitSettings:
    return PersistenceKitSettings(auth_provider=AuthProvider.REPOSITORY, identity_jwt_secret=SECRET, **changes)


@pytest.mark.asyncio
async def test_the_factory_keeps_the_sessions_in_the_database_and_one_provider_for_the_verifier(sqlite_backend):
    settings = _settings(
        identity_sessions_per_kind=1, identity_session_max_seconds=LONGEST, identity_reset_code_digits=6
    )
    provider = get_identity_provider(settings, reset_mail=_composed)
    await _user(provider)
    await provider.logout(refresh_token=(await _opened(provider, OFFICE)).refresh_token)
    started = await asyncio.gather(*(_login(provider, OFFICE) for _ in range(4)))
    opened = [start.login for start in started if start.login is not None]
    verifier = get_session_verifier(settings)
    alive = [login for login in opened if await _alive(provider, login)]
    session = (await provider.list_sessions(username=EMAIL))[0]
    claims = await verifier.verify(alive[0].access_token)
    await provider.close_session(username=EMAIL, session_id=session.session_id)

    assert get_identity_provider(settings) is provider
    assert len(alive) == 1 and claims["sid"] == session.session_id
    assert (session.device, session.place) == (OFFICE.device, OFFICE.place)
    assert await _refused(verifier.verify(alive[0].access_token)) == CLOSED


@pytest.mark.asyncio
async def test_an_app_that_asks_for_nothing_gets_no_table_of_sessions(sqlite_backend, monkeypatch):
    monkeypatch.delitem(ENTITY_CONFIG, IDENTITY_SESSION_KEY)

    provider = get_identity_provider(_settings())
    await _user(provider)
    login = await _opened(provider, OFFICE)

    assert await _alive(provider, login) and IDENTITY_SESSION_KEY not in ENTITY_CONFIG
