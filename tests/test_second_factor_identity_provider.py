import asyncio
import time
from uuid import uuid4

import pytest
import pytest_asyncio
from fastapi import HTTPException

import persistence_kit.security.factory as factory
from persistence_kit import Database
from persistence_kit.cache.memory import InMemoryTTLCache
from persistence_kit.repository.memory_repo.memory_repo import MemoryRepository
from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine
from persistence_kit.repository_factory.factory.repository_factory import _init_registry, _repo_cached
from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG
from persistence_kit.security import get_identity_provider, get_second_factor_provider
from persistence_kit.security.identity_records import (
    IDENTITY_REFRESH_TOKEN_KEY,
    IDENTITY_RESET_CODE_KEY,
    IDENTITY_SECOND_FACTOR_KEY,
    IDENTITY_TRUSTED_DEVICE_KEY,
    IDENTITY_USER_KEY,
    ensure_identity_entities_registered,
    ensure_second_factor_entities_registered,
)
from persistence_kit.security.providers.second_factor_identity_provider import (
    CODE_ATTEMPTS,
    RECOVERY_CODES,
    SecondFactorIdentityProvider,
)
from persistence_kit.security.registration import SecondFactorStep
from persistence_kit.security.token_verifiers.memory_jwt_verifier import MemoryJwtVerifier
from persistence_kit.security.totp import current_step, totp_code
from persistence_kit.settings import AuthProvider, PersistenceKitSettings

SECRET = "repository-identity-secret-with-32-chars"
SEALING_SECRET = "second-factor-secret-with-at-least-32-chars"
ISSUER = "kit-tests"
PASSWORD = "clave-de-prueba-1"
NEW_PASSWORD = "otra-clave-segura-2"
EMAIL = "ana.perez@example.org"
OPERATOR = "platform_operator"
KEYS = (
    IDENTITY_USER_KEY,
    IDENTITY_REFRESH_TOKEN_KEY,
    IDENTITY_RESET_CODE_KEY,
    IDENTITY_SECOND_FACTOR_KEY,
    IDENTITY_TRUSTED_DEVICE_KEY,
)


class Clock:
    def __init__(self) -> None:
        self.now = time.time()

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _id(entity):
    return entity.id


def _field(name: str):
    def read(entity):
        return getattr(entity, name)

    return read


def _repo(*unique: str) -> MemoryRepository:
    return MemoryRepository(id_getter=_id, unique_indexes={name: _field(name) for name in unique})


def _provider(clock: Clock, **options) -> SecondFactorIdentityProvider:
    parts = {
        "users": _repo("username", "email"),
        "refresh_tokens": _repo("jti"),
        "reset_codes": _repo(),
        "second_factors": _repo("username"),
        "trusted_devices": _repo("token_digest"),
        "cache": InMemoryTTLCache(),
        "sealing_secret": SEALING_SECRET,
        "second_factor_issuer": "Turnos de prueba",
        "jwt_secret": SECRET,
        "jwt_issuer": ISSUER,
        "session_cache_seconds": 0,
        "clock": clock,
    }
    return SecondFactorIdentityProvider(**{**parts, **options})


async def _user(provider, email: str = EMAIL, roles: tuple[str, ...] = ()) -> str:
    created = await provider.sign_up_user(email=email, password=PASSWORD)
    await provider.set_user_enabled(username=created.username, enabled=True)
    if roles:
        await provider.assign_user_roles(username=created.username, roles=roles)
    return created.username


def _code(secret: str, clock: Clock, drift: int = 0) -> str:
    return totp_code(secret, current_step(clock.now) + drift)


async def _challenge(provider, email: str = EMAIL, device_token: str | None = None, password: str = PASSWORD):
    started = await provider.start_login(email=email, password=password, device_token=device_token)
    assert started.login is None
    return started.challenge


async def _enrolled(provider, clock: Clock, email: str = EMAIL, trust_device: bool = False):
    challenge = await _challenge(provider, email)
    enrollment = await provider.start_enrollment(challenge_token=challenge.token)
    done = await provider.confirm_enrollment(
        challenge_token=challenge.token, code=_code(enrollment.secret, clock), trust_device=trust_device
    )
    clock.advance(60)
    return enrollment.secret, done


async def _refused(call) -> tuple[int, str]:
    with pytest.raises(HTTPException) as raised:
        await call
    return raised.value.status_code, raised.value.detail["code"]


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.mark.asyncio
async def test_the_first_login_opens_a_session_only_after_enrolling(clock):
    provider = _provider(clock)
    await _user(provider)

    challenge = await _challenge(provider)
    enrollment = await provider.start_enrollment(challenge_token=challenge.token)
    again = await provider.start_enrollment(challenge_token=challenge.token)
    done = await provider.confirm_enrollment(challenge_token=challenge.token, code=_code(enrollment.secret, clock))

    assert challenge.step is SecondFactorStep.ENROLL and challenge.expires_in == 600
    assert enrollment == again and "Turnos%20de%20prueba" in enrollment.uri
    assert (await provider.verify_access_token(access_token=done.login.access_token))["sub"] == EMAIL
    assert len(set(done.recovery_codes)) == done.recovery_codes_left == RECOVERY_CODES
    assert done.device_token is None


@pytest.mark.asyncio
async def test_the_password_alone_never_opens_a_session(clock):
    provider = _provider(clock)
    await _user(provider)
    before = await _refused(provider.authenticate_user(email=EMAIL, password=PASSWORD))
    await _enrolled(provider, clock)
    after = await _refused(provider.authenticate_user(email=EMAIL, password=PASSWORD))
    challenge = await _challenge(provider)

    assert before == after == (403, "SECOND_FACTOR_REQUIRED")
    assert challenge.step is SecondFactorStep.VERIFY
    assert await _refused(provider.verify_access_token(access_token=challenge.token)) == (401, "INVALID_TOKEN")
    assert await _refused(provider.refresh_tokens(refresh_token=challenge.token)) == (401, "INVALID_TOKEN")
    with pytest.raises(HTTPException):
        MemoryJwtVerifier(secret=SECRET, issuer=ISSUER, accepted_token_use=("access",)).verify(challenge.token)


@pytest.mark.asyncio
async def test_a_wrong_password_answers_the_same_with_and_without_second_factor(clock):
    provider = _provider(clock)
    await _user(provider)
    await _enrolled(provider, clock)

    assert await _refused(provider.start_login(email=EMAIL, password="otra")) == (401, "INVALID_CREDENTIALS")
    assert await _refused(provider.start_login(email="no@example.org", password="otra")) == (401, "INVALID_CREDENTIALS")


@pytest.mark.asyncio
async def test_each_code_opens_one_session_even_when_it_arrives_twice_at_once(clock):
    provider = _provider(clock)
    await _user(provider)
    secret, _ = await _enrolled(provider, clock)
    challenge = await _challenge(provider)
    code = _code(secret, clock)

    both = await asyncio.gather(
        provider.complete_login(challenge_token=challenge.token, code=code),
        provider.complete_login(challenge_token=challenge.token, code=code),
        return_exceptions=True,
    )
    later = await _refused(provider.complete_login(challenge_token=challenge.token, code=code))

    assert sorted(isinstance(answer, HTTPException) for answer in both) == [False, True]
    assert later == (400, "INVALID_SECOND_FACTOR_CODE")


@pytest.mark.asyncio
async def test_the_code_that_enrolled_does_not_open_another_session(clock):
    provider = _provider(clock)
    await _user(provider)
    challenge = await _challenge(provider)
    enrollment = await provider.start_enrollment(challenge_token=challenge.token)
    code = _code(enrollment.secret, clock)
    await provider.confirm_enrollment(challenge_token=challenge.token, code=code)

    second = await _challenge(provider)

    assert await _refused(provider.complete_login(challenge_token=second.token, code=code)) == (
        400,
        "INVALID_SECOND_FACTOR_CODE",
    )


@pytest.mark.asyncio
async def test_wrong_codes_lock_the_second_step_even_for_the_right_code(clock):
    provider = _provider(clock)
    await _user(provider)
    secret, _ = await _enrolled(provider, clock)
    wrong = "000000" if _code(secret, clock) != "000000" else "111111"

    answers = [
        await _refused(provider.complete_login(challenge_token=(await _challenge(provider)).token, code=wrong))
        for _ in range(CODE_ATTEMPTS)
    ]
    locked = await _refused(
        provider.complete_login(challenge_token=(await _challenge(provider)).token, code=_code(secret, clock))
    )

    assert set(answers) == {(400, "INVALID_SECOND_FACTOR_CODE")}
    assert locked == (429, "SECOND_FACTOR_LOCKED")


@pytest.mark.asyncio
async def test_a_burst_of_guesses_is_counted_before_it_is_checked(clock):
    provider = _provider(clock)
    await _user(provider)
    await _enrolled(provider, clock)
    challenge = await _challenge(provider)

    guesses = [provider.complete_login(challenge_token=challenge.token, code=f"{n:06d}") for n in range(40)]
    answers = await asyncio.gather(*guesses, return_exceptions=True)

    assert sum(answer.status_code == 429 for answer in answers) == 40 - CODE_ATTEMPTS


@pytest.mark.asyncio
async def test_a_recovery_code_works_once_and_in_any_spelling(clock):
    provider = _provider(clock)
    await _user(provider)
    _, done = await _enrolled(provider, clock)
    spelled = f" {done.recovery_codes[0].lower().replace('-', ' ')} "

    entered = await provider.complete_login(challenge_token=(await _challenge(provider)).token, code=spelled)
    clock.advance(3600)
    repeated = await _refused(
        provider.complete_login(challenge_token=(await _challenge(provider)).token, code=done.recovery_codes[0])
    )

    assert entered.recovery_codes_left == RECOVERY_CODES - 1
    assert repeated == (400, "INVALID_SECOND_FACTOR_CODE")


@pytest.mark.asyncio
async def test_new_recovery_codes_replace_the_old_ones_and_ask_for_a_code_of_the_app(clock):
    provider = _provider(clock)
    username = await _user(provider)
    secret, done = await _enrolled(provider, clock)

    refused = await _refused(provider.renew_recovery_codes(username=username, code=done.recovery_codes[0]))
    renewed = await provider.renew_recovery_codes(username=username, code=_code(secret, clock))
    old = await _refused(
        provider.complete_login(challenge_token=(await _challenge(provider)).token, code=done.recovery_codes[1])
    )

    assert refused == old == (400, "INVALID_SECOND_FACTOR_CODE")
    assert len(renewed) == RECOVERY_CODES and not set(renewed) & set(done.recovery_codes)


@pytest.mark.asyncio
async def test_a_trusted_device_skips_the_code_until_it_expires_and_only_for_its_owner(clock):
    provider = _provider(clock, trusted_device_seconds=3600)
    await _user(provider)
    await _user(provider, "luis@example.org")
    _, done = await _enrolled(provider, clock, trust_device=True)
    await _enrolled(provider, clock, "luis@example.org")

    trusted = await provider.start_login(email=EMAIL, password=PASSWORD, device_token=done.device_token)
    other = await _challenge(provider, "luis@example.org", done.device_token)
    forged = await _challenge(provider, EMAIL, "un-equipo-inventado")
    clock.advance(3600)
    expired = await _challenge(provider, EMAIL, done.device_token)

    assert trusted.login is not None and trusted.challenge is None
    assert {other.step, forged.step, expired.step} == {SecondFactorStep.VERIFY}


@pytest.mark.asyncio
async def test_a_trusted_device_still_needs_the_password(clock):
    provider = _provider(clock)
    await _user(provider)
    _, done = await _enrolled(provider, clock, trust_device=True)

    refused = await _refused(provider.start_login(email=EMAIL, password="otra", device_token=done.device_token))

    assert refused == (401, "INVALID_CREDENTIALS")


@pytest.mark.asyncio
async def test_an_excluded_role_cannot_trust_a_device_not_even_one_trusted_before(clock):
    provider = _provider(clock, trusted_device_excluded_roles=(OPERATOR,))
    username = await _user(provider)
    _, done = await _enrolled(provider, clock, trust_device=True)
    await provider.assign_user_roles(username=username, roles=(OPERATOR,))
    await _user(provider, "operador@example.org", (OPERATOR,))
    _, operator = await _enrolled(provider, clock, "operador@example.org", trust_device=True)

    promoted = await _challenge(provider, EMAIL, done.device_token)

    assert done.device_token and operator.device_token is None
    assert promoted.step is SecondFactorStep.VERIFY and not promoted.device_can_be_trusted


@pytest.mark.asyncio
async def test_changing_the_own_password_keeps_this_device_and_forgets_the_others(clock):
    provider = _provider(clock)
    await _user(provider)
    secret, first = await _enrolled(provider, clock, trust_device=True)
    second = await provider.complete_login(
        challenge_token=(await _challenge(provider)).token, code=_code(secret, clock), trust_device=True
    )

    changed = await provider.change_own_password(
        access_token=second.login.access_token,
        current_password=PASSWORD,
        new_password=NEW_PASSWORD,
        device_token=second.device_token,
    )

    assert (await provider.verify_access_token(access_token=changed.login.access_token))["sub"] == EMAIL
    assert await _refused(provider.verify_access_token(access_token=first.login.access_token)) == (401, "INVALID_TOKEN")
    here = await provider.start_login(email=EMAIL, password=NEW_PASSWORD, device_token=changed.device_token)
    assert here.login is not None
    for token in (first.device_token, second.device_token):
        assert (await _challenge(provider, EMAIL, token, NEW_PASSWORD)).step is SecondFactorStep.VERIFY


@pytest.mark.asyncio
async def test_a_wrong_current_password_changes_nothing(clock):
    provider = _provider(clock)
    await _user(provider)
    _, done = await _enrolled(provider, clock, trust_device=True)

    refused = await _refused(
        provider.change_own_password(
            access_token=done.login.access_token,
            current_password="otra",
            new_password=NEW_PASSWORD,
            device_token=done.device_token,
        )
    )
    still = await provider.start_login(email=EMAIL, password=PASSWORD, device_token=done.device_token)

    assert refused == (400, "INVALID_CURRENT_PASSWORD") and still.login is not None


@pytest.mark.asyncio
async def test_a_reset_password_forgets_devices_and_keeps_the_second_factor(clock):
    provider = _provider(clock)
    username = await _user(provider)
    _, done = await _enrolled(provider, clock, trust_device=True)

    reset = await provider.reset_user_password(username=username)

    challenge = await _challenge(provider, EMAIL, done.device_token, reset.temporary_password)
    assert challenge.step is SecondFactorStep.VERIFY


@pytest.mark.asyncio
async def test_resetting_the_second_factor_closes_sessions_and_asks_to_enroll_again(clock):
    provider = _provider(clock)
    username = await _user(provider)
    secret, done = await _enrolled(provider, clock, trust_device=True)

    assert (await provider.second_factor_status(username=username)).recovery_codes_left == RECOVERY_CODES
    assert await provider.enrolled_usernames(usernames=(username, "nadie@example.org")) == {username}
    assert await provider.reset_second_factor(username=username)
    assert not await provider.reset_second_factor(username=username)

    challenge = await _challenge(provider, EMAIL, done.device_token)
    enrollment = await provider.start_enrollment(challenge_token=challenge.token)
    assert challenge.step is SecondFactorStep.ENROLL and enrollment.secret != secret
    assert not (await provider.second_factor_status(username=username)).enrolled
    assert await provider.enrolled_usernames(usernames=(username,)) == frozenset()
    assert await _refused(provider.verify_access_token(access_token=done.login.access_token)) == (401, "INVALID_TOKEN")


@pytest.mark.asyncio
async def test_the_user_moves_to_another_phone_with_a_code_or_a_recovery_code(clock):
    provider = _provider(clock)
    username = await _user(provider)
    secret, first = await _enrolled(provider, clock)
    wrong = await _refused(provider.release_second_factor(username=username, code="una-clave"))
    still = await provider.second_factor_status(username=username)
    await provider.release_second_factor(username=username, code=_code(secret, clock))
    _, second = await _enrolled(provider, clock)
    await provider.release_second_factor(username=username, code=second.recovery_codes[0])

    assert wrong == (400, "INVALID_SECOND_FACTOR_CODE") and still.enrolled
    assert (await _challenge(provider)).step is SecondFactorStep.ENROLL
    for done in (first, second):
        refused = await _refused(provider.verify_access_token(access_token=done.login.access_token))
        assert refused == (401, "INVALID_TOKEN")
    assert await _refused(provider.release_second_factor(username=username, code="000000")) == (
        409,
        "SECOND_FACTOR_MISSING",
    )


@pytest.mark.asyncio
async def test_a_deleted_account_leaves_no_second_factor_for_the_next_one_with_its_email(clock):
    provider = _provider(clock)
    username = await _user(provider)
    _, done = await _enrolled(provider, clock, trust_device=True)
    await provider.delete_user(username=username)
    await _user(provider)

    assert (await _challenge(provider, EMAIL, done.device_token)).step is SecondFactorStep.ENROLL


@pytest.mark.asyncio
async def test_a_disabled_account_cannot_finish_a_login_it_started(clock):
    provider = _provider(clock)
    username = await _user(provider)
    secret, _ = await _enrolled(provider, clock)
    challenge = await _challenge(provider)
    await provider.set_user_enabled(username=username, enabled=False)

    assert await _refused(provider.complete_login(challenge_token=challenge.token, code=_code(secret, clock))) == (
        403,
        "ACCOUNT_DISABLED",
    )


@pytest.mark.asyncio
async def test_a_challenge_dies_with_its_time_its_step_and_its_password(clock):
    provider = _provider(clock)
    username = await _user(provider)
    enroll = await _challenge(provider)
    secret, done = await _enrolled(provider, clock)
    verify = await _challenge(provider)
    expired = (401, "SECOND_FACTOR_EXPIRED")

    assert await _refused(provider.start_enrollment(challenge_token=enroll.token)) == (409, "SECOND_FACTOR_ENROLLED")
    assert await _refused(provider.confirm_enrollment(challenge_token=enroll.token, code="000000")) == (
        409,
        "SECOND_FACTOR_ENROLLED",
    )
    assert await _refused(provider.start_enrollment(challenge_token=verify.token)) == expired
    assert await _refused(provider.complete_login(challenge_token=enroll.token, code=_code(secret, clock))) == expired
    assert await _refused(provider.complete_login(challenge_token=done.login.access_token, code="000000")) == expired
    clock.advance(1)
    await provider.reset_user_password(username=username)
    assert await _refused(provider.complete_login(challenge_token=verify.token, code=_code(secret, clock))) == expired
    clock.advance(600)
    assert await _refused(provider.start_enrollment(challenge_token=enroll.token)) == expired


@pytest.mark.asyncio
async def test_a_changed_sealing_key_is_reported_and_not_taken_for_a_wrong_code(clock):
    shared = {"users": _repo("username", "email"), "second_factors": _repo("username")}
    provider = _provider(clock, **shared)
    await _user(provider)
    secret, _ = await _enrolled(provider, clock)
    other = _provider(clock, **shared, sealing_secret=SEALING_SECRET[::-1])

    refused = await _refused(
        other.complete_login(challenge_token=(await _challenge(other)).token, code=_code(secret, clock))
    )

    assert refused == (503, "SECOND_FACTOR_UNREADABLE")


def test_the_settings_ask_for_the_secret_and_for_the_repository_provider(monkeypatch):
    enabled = {"identity_second_factor_enabled": True, "identity_jwt_secret": SECRET}
    with pytest.raises(ValueError, match="IDENTITY_SECOND_FACTOR_SECRET"):
        PersistenceKitSettings(auth_provider=AuthProvider.REPOSITORY, **enabled)
    with pytest.raises(ValueError, match="AUTH_PROVIDER=repository"):
        PersistenceKitSettings(identity_second_factor_secret=SEALING_SECRET, **enabled)
    with pytest.raises(HTTPException):
        get_second_factor_provider(PersistenceKitSettings(auth_provider=AuthProvider.REPOSITORY))
    monkeypatch.setenv("IDENTITY_TRUSTED_DEVICE_EXCLUDED_ROLES", "platform_operator, support")

    assert PersistenceKitSettings().identity_trusted_device_excluded_roles == ("platform_operator", "support")


@pytest_asyncio.fixture
async def sqlite_backend(tmp_path, monkeypatch):
    monkeypatch.setenv("REPO_DATABASE", Database.SQLITE.value)
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "identity.db"))
    ensure_identity_entities_registered()
    ensure_second_factor_entities_registered()
    suffix = uuid4().hex[:8]
    for key in KEYS:
        config = ENTITY_CONFIG[key]
        monkeypatch.setitem(ENTITY_CONFIG, key, {**config, "collection": f"{config['collection']}_{suffix}"})
    cached = (get_engine, _repo_cached, _init_registry, factory._second_factor_identity_provider)
    for function in cached:
        function.cache_clear()
    engine = get_engine(Database.SQLITE)
    yield tmp_path / "identity.db"
    await engine.dispose()
    for function in cached:
        function.cache_clear()


@pytest.mark.asyncio
async def test_the_factory_keeps_the_second_factor_in_the_database_of_the_app(sqlite_backend):
    settings = PersistenceKitSettings(
        auth_provider=AuthProvider.REPOSITORY,
        identity_jwt_secret=SECRET,
        identity_second_factor_enabled=True,
        identity_second_factor_secret=SEALING_SECRET,
    )
    provider = get_identity_provider(settings)
    assert provider is get_second_factor_provider(settings)
    await _user(provider)
    secret, done = await _enrolled(provider, Clock(), trust_device=True)
    factory._second_factor_identity_provider.cache_clear()
    _repo_cached.cache_clear()

    restarted = get_identity_provider(settings)
    again = await restarted.start_login(email=EMAIL, password=PASSWORD, device_token=done.device_token)

    assert restarted is not provider and again.login is not None
    assert (await _challenge(restarted)).step is SecondFactorStep.VERIFY
    stored = sqlite_backend.read_bytes()
    assert EMAIL.encode() in stored
    for hidden in (secret, done.device_token, *done.recovery_codes):
        assert hidden.encode() not in stored


@pytest.mark.asyncio
async def test_a_browser_that_starts_over_keeps_the_key_it_already_linked(clock):
    provider = _provider(clock)
    await _user(provider)
    first = await provider.start_enrollment(challenge_token=(await _challenge(provider)).token)
    clock.advance(1200)

    again = await _challenge(provider)
    second = await provider.start_enrollment(challenge_token=again.token, kept_token=first.kept_token)
    done = await provider.confirm_enrollment(
        challenge_token=again.token, code=_code(first.secret, clock), kept_token=second.kept_token
    )

    assert second.secret == first.secret and second.uri == first.uri
    assert first.kept_seconds == 3600 and 2398 <= second.kept_seconds <= 2400
    assert done.login is not None


@pytest.mark.asyncio
async def test_a_key_is_only_kept_for_its_browser_its_user_and_its_hour(clock):
    provider = _provider(clock)
    await _user(provider)
    other = await _user(provider, "luis.mora@example.org")
    first = await provider.start_enrollment(challenge_token=(await _challenge(provider)).token)
    elsewhere = await _challenge(provider)
    foreign = await _challenge(provider, other)

    secrets = [
        (await provider.start_enrollment(challenge_token=elsewhere.token)).secret,
        (await provider.start_enrollment(challenge_token=elsewhere.token, kept_token="no-es-un-token")).secret,
        (await provider.start_enrollment(challenge_token=elsewhere.token, kept_token=elsewhere.token)).secret,
        (await provider.start_enrollment(challenge_token=foreign.token, kept_token=first.kept_token)).secret,
    ]
    refused = await _refused(
        provider.confirm_enrollment(challenge_token=elsewhere.token, code=_code(first.secret, clock))
    )
    clock.advance(3001)
    late = await _challenge(provider)
    renewed = await provider.start_enrollment(challenge_token=late.token, kept_token=first.kept_token)

    assert first.secret not in secrets
    assert refused == (400, "INVALID_SECOND_FACTOR_CODE")
    assert renewed.secret != first.secret and renewed.kept_seconds == 3600


@pytest.mark.asyncio
async def test_the_token_that_keeps_a_key_opens_nothing_by_itself(clock):
    provider = _provider(clock)
    await _user(provider)
    enrollment = await provider.start_enrollment(challenge_token=(await _challenge(provider)).token)

    refused = await _refused(provider.start_enrollment(challenge_token=enrollment.kept_token))

    assert refused[0] == 401
    with pytest.raises(HTTPException):
        await provider.verify_access_token(access_token=enrollment.kept_token)
