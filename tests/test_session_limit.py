import pytest

from persistence_kit.security import SessionOrigin, get_identity_provider
from persistence_kit.security.providers.repository_identity_provider import SessionRequest
from tests.test_identity_sessions import (
    EMAIL,
    HOME,
    LONGEST,
    OFFICE,
    PHONE,
    Clock,
    _alive,
    _login,
    _opened,
    _provider,
    _second_factor,
    _settings,
    _user,
)

OTHER_EMAIL = "luis.gomez@example.org"
STUDIO = SessionOrigin("computer", "Edge en Windows")
LIBRARY = SessionOrigin("computer", "Firefox en Linux")


class Limits:
    def __init__(self, **limits: int) -> None:
        self.limits = limits
        self.asked: list[tuple[str, str]] = []

    async def __call__(self, username: str, kind: str) -> int:
        self.asked.append((username, kind))
        return self.limits.get(kind, 1)


@pytest.fixture
def clock() -> Clock:
    return Clock()


async def _devices(provider, email: str = EMAIL) -> list[str]:
    return [session.device for session in await provider.list_sessions(username=email)]


async def _open_all(provider, clock: Clock, *origins: SessionOrigin) -> list:
    opened = []
    for origin in origins:
        opened.append(await _opened(provider, origin))
        clock.advance(60)
    return opened


@pytest.mark.asyncio
async def test_each_kind_takes_the_limit_of_its_user(clock):
    limits = Limits(computer=2, phone=1)
    provider = _provider(clock, session_limit=limits)
    await _user(provider)
    await _open_all(provider, clock, OFFICE, HOME, PHONE)

    computer, phone = await _login(provider, STUDIO), await _login(provider, PHONE)

    assert computer.challenge.replacement.closing.device == OFFICE.device
    assert computer.challenge.replacement.also_closing == ()
    assert [row.device for row in computer.challenge.replacement.staying] == [PHONE.device, HOME.device]
    assert phone.challenge.replacement.closing.device == PHONE.device
    assert set(limits.asked) == {(EMAIL, "computer"), (EMAIL, "phone")}


@pytest.mark.asyncio
async def test_the_replacement_closes_only_the_idlest_of_two(clock):
    provider = _provider(clock, session_limit=Limits(computer=2))
    await _user(provider)
    office, home = await _open_all(provider, clock, OFFICE, HOME)
    await provider.refresh_tokens(refresh_token=office.refresh_token)
    clock.advance(60)

    asked = await _login(provider, STUDIO)
    done = await provider.replace_session(challenge_token=asked.challenge.token)

    assert asked.challenge.replacement.closing.device == HOME.device
    assert await _devices(provider) == [STUDIO.device, OFFICE.device]
    assert await _alive(provider, done.login) and not await _alive(provider, home)


@pytest.mark.asyncio
async def test_a_lower_limit_waits_for_the_next_login_and_shows_all_that_leave(clock):
    limits = Limits(computer=3)
    provider = _provider(clock, session_limit=limits)
    await _user(provider)
    opened = await _open_all(provider, clock, OFFICE, HOME, STUDIO)
    limits.limits["computer"] = 1
    kept = [await _alive(provider, login) for login in opened]
    renewed = await provider.refresh_tokens(refresh_token=opened[0].refresh_token)
    clock.advance(60)

    asked = await _login(provider, LIBRARY)
    replacement = asked.challenge.replacement
    waiting = await _devices(provider)
    await provider.replace_session(challenge_token=asked.challenge.token)

    assert kept == [True, True, True] and renewed.access_token and len(waiting) == 3
    assert replacement.closing.device == HOME.device
    assert [row.device for row in replacement.also_closing] == [STUDIO.device, OFFICE.device]
    assert replacement.staying == ()
    assert await _devices(provider) == [LIBRARY.device]


@pytest.mark.asyncio
async def test_what_was_shown_closes_even_if_the_limit_goes_up_meanwhile(clock):
    limits = Limits(computer=1)
    provider = _provider(clock, session_limit=limits)
    await _user(provider)
    await _open_all(provider, clock, OFFICE)
    asked = await _login(provider, HOME)
    limits.limits["computer"] = 3

    await provider.replace_session(challenge_token=asked.challenge.token)

    assert await _devices(provider) == [HOME.device]


@pytest.mark.asyncio
async def test_a_user_without_limit_opens_as_many_as_wanted(clock):
    provider = _provider(clock, session_limit=Limits(computer=0))
    await _user(provider)
    await _open_all(provider, clock, OFFICE, HOME, STUDIO, LIBRARY)

    assert len(await _devices(provider)) == 4


@pytest.mark.asyncio
async def test_the_limit_is_not_asked_with_the_setting_off(clock):
    limits = Limits(computer=1)
    provider = _provider(clock, sessions_per_kind=0, session_limit=limits)
    await _user(provider)
    await _open_all(provider, clock, OFFICE, HOME)

    assert len(await _devices(provider)) == 2 and limits.asked == []


@pytest.mark.asyncio
async def test_two_users_have_their_own_limits(clock):
    async def limit_of(username: str, kind: str) -> int:
        return 2 if username == EMAIL else 1

    provider = _second_factor(clock)
    provider.use_session_limit(limit_of)

    assert [await provider._limit_of(email, "computer") for email in (EMAIL, OTHER_EMAIL)] == [2, 1]


def test_the_request_of_a_version_before_is_still_read():
    before = {"origin": None, "replaces": None, "closing": "one", "trust_device": False, "mark": ""}

    assert SessionRequest.read(before).also_closing == ()
    assert "also_closing" not in SessionRequest(closing="one").saved()
    assert SessionRequest.read(SessionRequest(closing="one", also_closing=("two",)).saved()).also_closing == ("two",)


def test_the_factory_hands_the_limit_to_its_provider():
    limits = Limits()
    settings = _settings(identity_sessions_per_kind=1, identity_session_max_seconds=LONGEST)

    assert get_identity_provider(settings, session_limit=limits)._session_limit is limits
