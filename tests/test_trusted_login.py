import pytest

from persistence_kit.security import SecondFactorStep, TrustedLoginStarter
from persistence_kit.security.providers.memory_security_provider import MemorySecurityProvider
from persistence_kit.security.totp import current_step, totp_code
from tests.test_trusted_session import (
    CLASSROOM,
    EMAIL,
    ISSUER,
    PASSWORD,
    SECRET,
    TABLET,
    USERNAME,
    Clock,
    _code,
    _provider,
    _refused,
    _second_factor,
    _user,
)

WRONG = "otra-clave-mala"


@pytest.fixture
def clock() -> Clock:
    return Clock()


async def _linked(provider, clock) -> tuple[str, str]:
    started = await provider.start_login(email=EMAIL, password=PASSWORD, origin=TABLET)
    linking = await provider.start_enrollment(challenge_token=started.challenge.token)
    done = await provider.confirm_enrollment(
        challenge_token=started.challenge.token, code=totp_code(linking.secret, current_step(clock())), trust_device=True
    )
    clock.advance(60)
    return linking.secret, done.device_token


@pytest.mark.asyncio
async def test_without_a_second_factor_it_opens_the_session(clock):
    provider = _provider(clock)
    await _user(provider)

    started = await provider.start_trusted_login(username=" Ana.Perez@Example.org ", origin=TABLET)

    assert started.challenge is None and started.login.access_token
    assert [session.device for session in await provider.list_sessions(username=USERNAME)] == [TABLET.device]
    assert (await provider._user(USERNAME)).last_login_at == clock.now


@pytest.mark.asyncio
async def test_a_user_without_an_app_is_asked_to_link_it(clock):
    provider = _second_factor(clock)
    await _user(provider)

    started = await provider.start_trusted_login(username=USERNAME, origin=TABLET)

    assert started.login is None and started.challenge.step is SecondFactorStep.ENROLL
    assert await provider.list_sessions(username=USERNAME) == ()


@pytest.mark.asyncio
async def test_the_code_is_still_asked_and_opens_the_session(clock):
    provider = _second_factor(clock)
    await _user(provider)
    secret, _ = await _linked(provider, clock)

    started = await provider.start_trusted_login(username=USERNAME)
    refused = await _refused(provider.complete_login(challenge_token=started.challenge.token, code="000000"))
    done = await provider.complete_login(challenge_token=started.challenge.token, code=totp_code(secret, current_step(clock())))

    assert started.login is None and started.challenge.step is SecondFactorStep.VERIFY
    assert refused.status_code == 400
    assert done.login.access_token


@pytest.mark.asyncio
async def test_a_remembered_device_skips_the_code_as_in_a_login(clock):
    provider = _second_factor(clock)
    await _user(provider)
    _, device = await _linked(provider, clock)

    trusted = await provider.start_trusted_login(username=USERNAME, device_token=device)
    strange = await provider.start_trusted_login(username=USERNAME, device_token="otro-equipo")

    assert trusted.login is not None
    assert strange.challenge.step is SecondFactorStep.VERIFY


@pytest.mark.asyncio
async def test_the_limit_of_sessions_asks_which_one_to_close(clock):
    provider = _provider(clock)
    await _user(provider)
    await provider.start_trusted_login(username=USERNAME, origin=TABLET)

    started = await provider.start_trusted_login(username=USERNAME, origin=CLASSROOM)

    assert started.login is None and started.challenge.step is SecondFactorStep.SESSION


@pytest.mark.asyncio
async def test_unknown_disabled_and_locked_users_are_refused_like_in_a_login(clock):
    provider = _provider(clock)
    await _user(provider)
    await _user(provider, "apagada@example.org", enabled=False)

    unknown = await _refused(provider.start_trusted_login(username="nadie@example.org"))
    disabled = await _refused(provider.start_trusted_login(username="apagada@example.org"))
    for _ in range(2):
        await _refused(provider.authenticate_user(email=EMAIL, password=WRONG))
    locked = await _refused(provider.start_trusted_login(username=USERNAME))

    assert _code(unknown) == (401, "INVALID_CREDENTIALS")
    assert _code(disabled) == (403, "ACCOUNT_DISABLED")
    assert _code(locked) == (429, "ACCOUNT_LOCKED")


@pytest.mark.asyncio
async def test_without_a_lockout_a_known_email_does_the_same_work_as_an_unknown_one(clock, monkeypatch):
    provider = _provider(clock, lockout_attempts=0)
    await _user(provider)
    writes = []

    async def noted(user) -> None:
        writes.append(user.username)

    monkeypatch.setattr(provider._users, "update", noted)
    known = await _refused(provider.start_login(email=EMAIL, password=WRONG))
    unknown = await _refused(provider.start_login(email="nadie@example.org", password=WRONG))

    assert known.detail == unknown.detail and known.status_code == unknown.status_code
    assert writes == []


@pytest.mark.asyncio
async def test_an_existing_email_is_hashed_like_a_new_one_when_signing_up(clock, monkeypatch):
    provider = _provider(clock)
    await _user(provider)
    hashed, kept = [], provider._hash

    async def noted(password: str) -> str:
        hashed.append(password)
        return await kept(password)

    monkeypatch.setattr(provider, "_hash", noted)
    repeated = await _refused(provider.sign_up_user(email=EMAIL, password=PASSWORD))
    await provider.sign_up_user(email="nueva@example.org", password=PASSWORD)

    assert _code(repeated) == (409, "USER_EXISTS")
    assert hashed == [PASSWORD, PASSWORD]


@pytest.mark.asyncio
async def test_the_credentials_are_confirmed_without_opening_a_session(clock):
    provider = _provider(clock)
    await _user(provider)

    wrong = await _refused(provider.confirm_credentials(username=USERNAME, password=WRONG))
    await provider.confirm_credentials(username=USERNAME, password=PASSWORD)

    assert _code(wrong) == (400, "INVALID_CURRENT_PASSWORD")
    assert await provider.list_sessions(username=USERNAME) == ()


@pytest.mark.asyncio
async def test_with_a_second_factor_the_code_is_confirmed_too_and_only_once(clock):
    provider = _second_factor(clock)
    await _user(provider)
    secret, _ = await _linked(provider, clock)
    code = totp_code(secret, current_step(clock()))

    without = await _refused(provider.confirm_credentials(username=USERNAME, password=PASSWORD))
    await provider.confirm_credentials(username=USERNAME, password=PASSWORD, code=code)
    again = await _refused(provider.confirm_credentials(username=USERNAME, password=PASSWORD, code=code))

    assert without.status_code == again.status_code == 400


@pytest.mark.asyncio
async def test_inside_a_session_the_code_alone_confirms_who_it_is(clock):
    provider = _second_factor(clock)
    await _user(provider)
    secret, _ = await _linked(provider, clock)
    code = totp_code(secret, current_step(clock()))

    blank = await _refused(provider.confirm_second_factor(username=USERNAME, code=""))
    await provider.confirm_second_factor(username=USERNAME, code=code)
    again = await _refused(provider.confirm_second_factor(username=USERNAME, code=code))

    assert blank.status_code == again.status_code == 400


def test_only_the_repository_providers_start_trusted_logins(clock):
    assert isinstance(_provider(clock), TrustedLoginStarter)
    assert isinstance(_second_factor(clock), TrustedLoginStarter)
    assert not isinstance(MemorySecurityProvider(jwt_secret=SECRET, jwt_issuer=ISSUER), TrustedLoginStarter)
