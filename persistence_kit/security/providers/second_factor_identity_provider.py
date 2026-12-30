import secrets
from dataclasses import replace
from uuid import UUID

from fastapi import HTTPException, status

from persistence_kit.cache.contracts import Cache
from persistence_kit.contracts.repository import Repository
from persistence_kit.security.identity_records import IdentitySecondFactor, IdentityTrustedDevice, IdentityUser
from persistence_kit.security.providers.repository_identity_provider import (
    ANY_SESSION,
    RepositoryIdentityProvider,
    SessionRequest,
    _error,
    _invalid_token,
    _normalized,
    _second_factor_required,
)
from persistence_kit.security.registration import (
    LoginChallenge,
    LoginResult,
    LoginStart,
    SecondFactorEnrollment,
    SecondFactorLogin,
    SecondFactorStatus,
    SecondFactorStep,
    SessionOrigin,
    SessionReplacement,
    UserStatusUpdateResult,
)
from persistence_kit.security.sealing import SealedSecretError, SecretSealer
from persistence_kit.security.totp import (
    TOTP_DIGITS,
    TOTP_DRIFT_STEPS,
    TOTP_SECRET_BYTES,
    TOTP_STEP_SECONDS,
    encode_totp_secret,
    matching_step,
    provisioning_uri,
)

CODE_ATTEMPTS = 5
CODE_LOCK_SECONDS = 900
RECOVERY_CODES = 10
RECOVERY_CODE_LENGTH = 10
RECOVERY_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
DEVICE_TOKEN_BYTES = 32
ENROLLMENT = "enrollment"
KEPT_ENROLLMENT_SECONDS = 3600
USED_STEP_SECONDS = TOTP_STEP_SECONDS * (2 * TOTP_DRIFT_STEPS + 2)


def _wrong_code() -> HTTPException:
    return _error(status.HTTP_400_BAD_REQUEST, "INVALID_SECOND_FACTOR_CODE", "El código no es válido.")


def _too_many_codes() -> HTTPException:
    return _error(
        status.HTTP_429_TOO_MANY_REQUESTS,
        "SECOND_FACTOR_LOCKED",
        "Demasiados códigos equivocados. Intenta de nuevo en unos minutos.",
        headers={"Retry-After": str(CODE_LOCK_SECONDS)},
    )


def _already_enrolled() -> HTTPException:
    return _error(status.HTTP_409_CONFLICT, "SECOND_FACTOR_ENROLLED", "La cuenta ya tiene verificación en dos pasos.")


def _not_enrolled() -> HTTPException:
    return _error(status.HTTP_409_CONFLICT, "SECOND_FACTOR_MISSING", "La cuenta no tiene verificación en dos pasos.")


def _unreadable() -> HTTPException:
    return _error(
        status.HTTP_503_SERVICE_UNAVAILABLE,
        "SECOND_FACTOR_UNREADABLE",
        "El código no se puede comprobar en este momento.",
    )


def _compact(code: str) -> str:
    return "".join(code.split()).replace("-", "").upper()


def _is_totp(code: str) -> bool:
    return len(code) == TOTP_DIGITS and code.isascii() and code.isdigit()


def _digests(factor: IdentitySecondFactor) -> list[str]:
    return [digest for digest in factor.recovery_digests.split(",") if digest]


def _spaced(code: str) -> str:
    half = RECOVERY_CODE_LENGTH // 2
    return f"{code[:half]}-{code[half:]}"


def _new_recovery_code() -> str:
    return "".join(secrets.choice(RECOVERY_ALPHABET) for _ in range(RECOVERY_CODE_LENGTH))


class SecondFactorIdentityProvider(RepositoryIdentityProvider):
    """Email and password users who also prove a TOTP code before a session opens."""

    def __init__(
        self,
        *,
        second_factors: Repository[IdentitySecondFactor, UUID],
        trusted_devices: Repository[IdentityTrustedDevice, UUID],
        cache: Cache,
        sealing_secret: str,
        second_factor_issuer: str,
        challenge_seconds: int = 600,
        trusted_device_seconds: int = 2_592_000,
        trusted_device_excluded_roles: tuple[str, ...] = (),
        **identity,
    ) -> None:
        super().__init__(cache=cache, challenge_seconds=challenge_seconds, **identity)
        self._second_factors = second_factors
        self._trusted_devices = trusted_devices
        self._sealer = SecretSealer(sealing_secret)
        self._second_factor_issuer = second_factor_issuer
        self._trusted_device_seconds = trusted_device_seconds
        self._kept_enrollment_seconds = max(KEPT_ENROLLMENT_SECONDS, 2 * challenge_seconds)
        self._excluded_roles = frozenset(_normalized(role) for role in trusted_device_excluded_roles)

    async def _factor(self, username: str) -> IdentitySecondFactor | None:
        return await self._second_factors.get_by_index("username", username)

    async def _required_factor(self, username: str) -> IdentitySecondFactor:
        factor = await self._factor(username)
        if factor is None:
            raise _not_enrolled()
        return factor

    def _can_trust_devices(self, user: IdentityUser) -> bool:
        return self._trusted_device_seconds > 0 and self._excluded_roles.isdisjoint(user.roles.split(","))

    def _device_digest(self, username: str, token: str) -> str:
        return self._sealer.digest("device", username, token).hex()

    async def _trusted_device(self, user: IdentityUser, token: str | None) -> IdentityTrustedDevice | None:
        if not token or not self._can_trust_devices(user):
            return None
        device = await self._trusted_devices.get_by_index("token_digest", self._device_digest(user.username, token))
        if device is None or device.username != user.username or device.expires_at <= self._clock():
            return None
        return device

    async def _devices_of(self, username: str) -> list[IdentityTrustedDevice]:
        return list(await self._trusted_devices.list_by_fields({"username": username}, limit=None))

    async def _forget_devices(self, username: str) -> None:
        for device in await self._devices_of(username):
            await self._trusted_devices.delete(device.id)

    async def _trust_device(self, user: IdentityUser) -> str | None:
        if not self._can_trust_devices(user):
            return None
        now = self._clock()
        for device in await self._devices_of(user.username):
            if device.expires_at <= now:
                await self._trusted_devices.delete(device.id)
        token = secrets.token_urlsafe(DEVICE_TOKEN_BYTES)
        await self._trusted_devices.add(
            IdentityTrustedDevice(
                username=user.username,
                token_digest=self._device_digest(user.username, token),
                created_at=now,
                expires_at=now + self._trusted_device_seconds,
            )
        )
        return token

    async def _challenge(
        self,
        user: IdentityUser,
        step: SecondFactorStep,
        request: SessionRequest,
        replacement: SessionReplacement | None = None,
    ) -> LoginChallenge:
        challenge = await super()._challenge(user, step, request, replacement)
        asks_code = step is not SecondFactorStep.SESSION
        return replace(challenge, device_can_be_trusted=asks_code and self._can_trust_devices(user))

    async def _second_step_mark(self, user: IdentityUser) -> str:
        factor = await self._factor(user.username)
        return str(factor.id) if factor is not None else ""

    def _enrollment_secret(self, username: str, challenge_id: str) -> str:
        return encode_totp_secret(self._sealer.derive("enrollment", username, challenge_id, size=TOTP_SECRET_BYTES))

    def _kept_enrollment(self, username: str, token: str | None) -> tuple[str, int] | None:
        if not token:
            return None
        try:
            payload = self._decode(token, ENROLLMENT)
        except HTTPException:
            return None
        if payload.get("sub") != username:
            return None
        return str(payload["jti"]), int(float(payload["exp"]) - self._clock())

    def _enrollment_token(self, username: str, enrollment_id: str) -> str:
        now = int(self._clock())
        return self._encode(
            {
                "sub": username,
                "iss": self._issuer,
                "iat": now,
                "exp": now + self._kept_enrollment_seconds,
                "token_use": ENROLLMENT,
                "jti": enrollment_id,
            }
        )

    def _attempts_key(self, username: str) -> str:
        return f"attempts:{self._sealer.digest('attempts', username).hex()}"

    async def _count_attempt(self, username: str) -> None:
        if await self._cache.increment(self._attempts_key(username), ttl_seconds=CODE_LOCK_SECONDS) > CODE_ATTEMPTS:
            raise _too_many_codes()

    async def _first_use(self, username: str, mark: str) -> bool:
        key = f"used:{self._sealer.digest('used', username, mark).hex()}"
        return await self._cache.increment(key, ttl_seconds=USED_STEP_SECONDS) == 1

    def _recovery_digest(self, username: str, code: str) -> str:
        return self._sealer.digest("recovery", username, code).hex()

    def _new_recovery_codes(self, username: str) -> tuple[tuple[str, ...], str]:
        codes = [_new_recovery_code() for _ in range(RECOVERY_CODES)]
        digests = ",".join(self._recovery_digest(username, code) for code in codes)
        return tuple(_spaced(code) for code in codes), digests

    def _open_secret(self, factor: IdentitySecondFactor) -> str:
        try:
            return self._sealer.open(factor.sealed_secret, context=factor.username)
        except SealedSecretError as error:
            raise _unreadable() from error

    async def _spend_totp(self, factor: IdentitySecondFactor, code: str) -> None:
        secret = self._open_secret(factor)
        step = matching_step(secret, code, self._clock(), after=factor.last_step)
        if step is None or not await self._first_use(factor.username, f"{secret}:{step}"):
            raise _wrong_code()
        factor.last_step = step

    async def _spend_recovery_code(self, factor: IdentitySecondFactor, code: str) -> None:
        digest = self._recovery_digest(factor.username, code)
        digests = _digests(factor)
        if digest not in digests or not await self._first_use(factor.username, digest):
            raise _wrong_code()
        factor.recovery_digests = ",".join(kept for kept in digests if kept != digest)

    async def _spend_code(self, factor: IdentitySecondFactor, code: str, *, recovery_allowed: bool) -> None:
        await self._count_attempt(factor.username)
        given = _compact(code)
        if _is_totp(given):
            await self._spend_totp(factor, given)
        elif recovery_allowed:
            await self._spend_recovery_code(factor, given)
        else:
            raise _wrong_code()
        await self._cache.delete(self._attempts_key(factor.username))

    async def _session(
        self,
        user: IdentityUser,
        factor: IdentitySecondFactor,
        trust_device: bool,
        codes: tuple[str, ...] = (),
        request: SessionRequest = ANY_SESSION,
    ) -> SecondFactorLogin:
        return SecondFactorLogin(
            login=await self._open_session(user, request),
            recovery_codes=codes,
            recovery_codes_left=len(_digests(factor)),
            device_token=await self._trust_device(user) if trust_device else None,
        )

    async def _entered(self, user: IdentityUser, login: LoginResult, request: SessionRequest) -> SecondFactorLogin:
        return SecondFactorLogin(
            login=login,
            recovery_codes_left=len(_digests(await self._required_factor(user.username))),
            device_token=await self._trust_device(user) if request.trust_device else None,
        )

    async def authenticate_user(
        self, *, email: str, password: str, origin: SessionOrigin | None = None
    ) -> LoginResult:
        await self._check_credentials(email=email, password=password)
        raise _second_factor_required()

    async def _second_factor_applies(self, user: IdentityUser) -> bool:
        return True

    async def _first_step(self, user: IdentityUser, request: SessionRequest, device_token: str | None) -> LoginStart:
        if await self._factor(user.username) is None:
            return LoginStart(challenge=await self._challenge(user, SecondFactorStep.ENROLL, request))
        if await self._trusted_device(user, device_token) is not None:
            return await self._open_or_ask(user, request)
        return LoginStart(challenge=await self._challenge(user, SecondFactorStep.VERIFY, request))

    async def start_enrollment(
        self, *, challenge_token: str, kept_token: str | None = None
    ) -> SecondFactorEnrollment:
        answered = await self._challenged(challenge_token, SecondFactorStep.ENROLL)
        user = answered.user
        if await self._factor(user.username) is not None:
            raise _already_enrolled()
        kept = self._kept_enrollment(user.username, kept_token)
        if kept is None or kept[1] <= self._challenge_seconds:
            token = self._enrollment_token(user.username, answered.challenge_id)
            kept = answered.challenge_id, self._kept_enrollment_seconds
        else:
            token = kept_token
        secret = self._enrollment_secret(user.username, kept[0])
        uri = provisioning_uri(secret, account=user.email, issuer=self._second_factor_issuer)
        return SecondFactorEnrollment(secret=secret, uri=uri, kept_token=token, kept_seconds=kept[1])

    async def confirm_enrollment(
        self, *, challenge_token: str, code: str, trust_device: bool = False, kept_token: str | None = None
    ) -> SecondFactorLogin:
        answered = await self._challenged(challenge_token, SecondFactorStep.ENROLL)
        user = answered.user
        if await self._factor(user.username) is not None:
            raise _already_enrolled()
        kept = self._kept_enrollment(user.username, kept_token)
        secret = self._enrollment_secret(user.username, answered.challenge_id if kept is None else kept[0])
        codes, digests = self._new_recovery_codes(user.username)
        factor = IdentitySecondFactor(
            username=user.username,
            sealed_secret=self._sealer.seal(secret, context=user.username),
            enrolled_at=self._clock(),
            recovery_digests=digests,
        )
        await self._spend_code(factor, code, recovery_allowed=False)
        await self._second_factors.add(factor)
        return await self._session(user, factor, trust_device, codes, answered.request)

    async def complete_login(
        self, *, challenge_token: str, code: str, trust_device: bool = False
    ) -> SecondFactorLogin:
        answered = await self._challenged(challenge_token, SecondFactorStep.VERIFY)
        user = answered.user
        factor = await self._required_factor(user.username)
        await self._spend_code(factor, code, recovery_allowed=True)
        await self._second_factors.update(factor)
        request = replace(answered.request, trust_device=trust_device)
        started = await self._open_or_ask(user, request)
        if started.login is None:
            return SecondFactorLogin(challenge=started.challenge, recovery_codes_left=len(_digests(factor)))
        return await self._entered(user, started.login, request)

    async def change_own_password(
        self,
        *,
        access_token: str,
        current_password: str,
        new_password: str,
        device_token: str | None = None,
        origin: SessionOrigin | None = None,
    ) -> SecondFactorLogin:
        payload = await self.verify_access_token(access_token=access_token)
        user = await self._user(str(payload["sub"]))
        if user is None:
            raise _invalid_token()
        factor = await self._required_factor(user.username)
        trusted = await self._trusted_device(user, device_token) is not None
        await self.change_password(
            access_token=access_token, current_password=current_password, new_password=new_password
        )
        renewed = await self._require_user(user.username)
        return await self._session(renewed, factor, trusted, request=self._session_request(renewed, origin))

    async def _set_password(self, user: IdentityUser, password: str) -> None:
        await super()._set_password(user, password)
        await self._forget_devices(user.username)

    async def set_user_enabled(self, *, username: str, enabled: bool) -> UserStatusUpdateResult:
        result = await super().set_user_enabled(username=username, enabled=enabled)
        if not enabled:
            await self._forget_devices(result.username)
        return result

    async def delete_user(self, *, username: str) -> None:
        await super().delete_user(username=username)
        await self._forget_second_factor(_normalized(username))

    async def _forget_second_factor(self, username: str) -> bool:
        await self._forget_devices(username)
        factor = await self._factor(username)
        if factor is None:
            return False
        await self._second_factors.delete(factor.id)
        return True

    async def second_factor_status(self, *, username: str) -> SecondFactorStatus:
        factor = await self._factor(_normalized(username))
        if factor is None:
            return SecondFactorStatus(enrolled=False)
        return SecondFactorStatus(
            enrolled=True, enrolled_at=factor.enrolled_at, recovery_codes_left=len(_digests(factor))
        )

    async def enrolled_usernames(self, *, usernames: tuple[str, ...]) -> frozenset[str]:
        wanted = [_normalized(username) for username in dict.fromkeys(usernames)]
        if not wanted:
            return frozenset()
        rows = await self._second_factors.list_by_fields({"username": wanted}, limit=None)
        return frozenset(row.username for row in rows)

    async def confirm_credentials(self, *, username: str, password: str, code: str = "") -> None:
        await super().confirm_credentials(username=username, password=password)
        await self.confirm_second_factor(username=username, code=code)

    async def confirm_second_factor(self, *, username: str, code: str) -> None:
        factor = await self._required_factor(_normalized(username))
        await self._spend_code(factor, code, recovery_allowed=False)

    async def renew_recovery_codes(self, *, username: str, code: str) -> tuple[str, ...]:
        factor = await self._required_factor(_normalized(username))
        await self._spend_code(factor, code, recovery_allowed=False)
        codes, factor.recovery_digests = self._new_recovery_codes(factor.username)
        await self._second_factors.update(factor)
        return codes

    async def release_second_factor(self, *, username: str, code: str) -> None:
        factor = await self._required_factor(_normalized(username))
        await self._spend_code(factor, code, recovery_allowed=True)
        await self.reset_second_factor(username=factor.username)

    async def reset_second_factor(self, *, username: str) -> bool:
        user = await self._require_user(username)
        forgotten = await self._forget_second_factor(user.username)
        await self._cache.delete(self._attempts_key(user.username))
        await self._revoke_sessions(user.username)
        return forgotten
