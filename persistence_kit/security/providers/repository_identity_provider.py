import asyncio
import hashlib
import hmac
import secrets
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID, uuid4

from fastapi import HTTPException, status

from persistence_kit.cache.contracts import Cache
from persistence_kit.contracts.repository import Repository
from persistence_kit.mail.contracts import MailSender
from persistence_kit.mail.message import MailMessage
from persistence_kit.security.identity_records import (
    IdentityRefreshToken,
    IdentityResetCode,
    IdentitySession,
    IdentityUser,
)
from persistence_kit.security.passwords import DEFAULT_SCRYPT_COST, ScryptCost, hash_password, needs_rehash, verify_password
from persistence_kit.security.ports import IdentityProvider
from persistence_kit.security.registration import (
    LoginChallenge,
    LoginResult,
    LoginStart,
    LogoutResult,
    OpenSession,
    PasswordChangeResult,
    PasswordResetCodeRequestResult,
    PasswordResetConfirmResult,
    PasswordResetResult,
    RefreshTokensResult,
    RegisteredUserResult,
    RegisteredUsersPageResult,
    RegistrationResult,
    RoleAssignmentResult,
    SecondFactorLogin,
    SecondFactorStep,
    SessionOrigin,
    SessionReplacement,
    UserStatusUpdateResult,
)

ACCESS = "access"
ID = "id"
REFRESH = "refresh"
CHALLENGE = "second_factor"
ALGORITHM = "HS256"
MIN_SECRET_LENGTH = 32
MAX_PASSWORD_LENGTH = 512
MAX_RESET_ATTEMPTS = 5
MAX_CACHED_SESSIONS = 4096
PAGE = 200
MIN_RESET_DIGITS = 6
MAX_RESET_DIGITS = 10
NEWER_BY_SECONDS = 0.001
SESSION_CLOSED = "La sesión ya se cerró."
RESET_MESSAGE = "Si el usuario existe, se envió el código de recuperación al correo."
RESET_SUBJECT = "Código para restablecer la contraseña"
DECODE_OPTIONS = {"verify_aud": False, "verify_exp": False, "verify_iat": False, "require": ["exp", "iat", "sub"]}


def _error(status_code: int, code: str, message: str, headers: dict[str, str] | None = None) -> HTTPException:
    return HTTPException(status_code=status_code, detail={"code": code, "message": message}, headers=headers)


def _invalid_credentials() -> HTTPException:
    return _error(status.HTTP_401_UNAUTHORIZED, "INVALID_CREDENTIALS", "Credenciales inválidas.")


def _invalid_token(message: str = "Token inválido o expirado.") -> HTTPException:
    return _error(status.HTTP_401_UNAUTHORIZED, "INVALID_TOKEN", message)


def _disabled() -> HTTPException:
    return _error(status.HTTP_403_FORBIDDEN, "ACCOUNT_DISABLED", "La cuenta está deshabilitada.")


def _not_found() -> HTTPException:
    return _error(status.HTTP_404_NOT_FOUND, "USER_NOT_FOUND", "Usuario no encontrado.")


def _invalid_reset() -> HTTPException:
    return _error(status.HTTP_400_BAD_REQUEST, "INVALID_RESET_REQUEST", "Código inválido o expirado. Solicita uno nuevo.")


def _wrong_current_password() -> HTTPException:
    return _error(status.HTTP_400_BAD_REQUEST, "INVALID_CURRENT_PASSWORD", "La contraseña actual no coincide.")


def _expired_challenge() -> HTTPException:
    return _error(
        status.HTTP_401_UNAUTHORIZED, "SECOND_FACTOR_EXPIRED", "La verificación venció. El ingreso empieza de nuevo."
    )


def _replacement_required() -> HTTPException:
    return _error(
        status.HTTP_403_FORBIDDEN, "SESSION_REPLACEMENT_REQUIRED", "Hay otra sesión abierta en un equipo del mismo tipo."
    )


def _second_factor_required() -> HTTPException:
    return _error(status.HTTP_403_FORBIDDEN, "SECOND_FACTOR_REQUIRED", "Falta el código de verificación.")


def _normalized(value: str) -> str:
    return value.strip().lower()


def _clean(value: str | None) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _code_digest(code: str) -> str:
    return hashlib.sha256(code.encode("utf-8")).hexdigest()


def _by_username(user: RegisteredUserResult) -> str:
    return user.username


def _role_list(roles: str) -> list[str]:
    return [role for role in roles.split(",") if role]


def _joined_roles(roles: list[str]) -> str:
    return ",".join(dict.fromkeys(roles))


def _idle_order(row: IdentitySession) -> tuple[float, float, str]:
    return row.last_used_at, row.started_at, row.session_id


def _open_session_view(row: IdentitySession) -> OpenSession:
    return OpenSession(
        session_id=row.session_id,
        kind=row.kind,
        device=row.device,
        place=row.place,
        started_at=row.started_at,
        last_used_at=row.last_used_at,
        ends_at=row.ends_at,
    )


ResetMail = Callable[[str, str, int], MailMessage]
SessionLimit = Callable[[str, str], Awaitable[int]]


@dataclass(frozen=True)
class SessionRequest:
    """What a login remembers between its steps about the session it is going to open."""

    origin: SessionOrigin | None = None
    replaces: str | None = None
    closing: str | None = None
    trust_device: bool = False
    mark: str = ""
    also_closing: tuple[str, ...] = ()

    def saved(self) -> dict[str, Any]:
        origin = self.origin
        also_closing = {"also_closing": list(self.also_closing)} if self.also_closing else {}
        return {
            "origin": [origin.kind, origin.device, origin.place] if origin is not None else None,
            "replaces": self.replaces,
            "closing": self.closing,
            "trust_device": self.trust_device,
            "mark": self.mark,
            **also_closing,
        }

    @classmethod
    def read(cls, saved: dict[str, Any]) -> "SessionRequest":
        origin = saved["origin"]
        return cls(
            **{
                **saved,
                "origin": SessionOrigin(*origin) if origin else None,
                "also_closing": tuple(saved.get("also_closing", ())),
            }
        )


ANY_SESSION = SessionRequest()


@dataclass(frozen=True)
class AnsweredChallenge:
    user: IdentityUser
    challenge_id: str
    request: SessionRequest


class RepositoryIdentityProvider(IdentityProvider):
    def __init__(
        self,
        *,
        users: Repository[IdentityUser, UUID],
        refresh_tokens: Repository[IdentityRefreshToken, UUID],
        reset_codes: Repository[IdentityResetCode, UUID],
        jwt_secret: str,
        jwt_issuer: str,
        access_ttl_seconds: int = 900,
        refresh_ttl_seconds: int = 1_209_600,
        lockout_attempts: int = 5,
        lockout_seconds: int = 900,
        reset_code_ttl_seconds: int = 900,
        password_min_length: int = 10,
        mail_sender: MailSender | None = None,
        reset_mail_subject: str = RESET_SUBJECT,
        password_cost: ScryptCost = DEFAULT_SCRYPT_COST,
        session_cache_seconds: float = 5.0,
        clock: Callable[[], float] = time.time,
        reset_code_digits: int = 0,
        reset_mail: ResetMail | None = None,
        sessions: Repository[IdentitySession, UUID] | None = None,
        sessions_per_kind: int = 0,
        session_max_seconds: int = 0,
        challenge_seconds: int = 600,
        cache: Cache | None = None,
        session_limit: SessionLimit | None = None,
    ) -> None:
        if len(jwt_secret) < MIN_SECRET_LENGTH:
            raise ValueError(f"The signing secret needs at least {MIN_SECRET_LENGTH} characters.")
        if session_cache_seconds < 0:
            raise ValueError("The session cache cannot last a negative time.")
        if reset_code_digits and not MIN_RESET_DIGITS <= reset_code_digits <= MAX_RESET_DIGITS:
            raise ValueError(f"A reset code has from {MIN_RESET_DIGITS} to {MAX_RESET_DIGITS} digits, or 0 for the long one.")
        if sessions_per_kind > 0 and (sessions is None or cache is None):
            raise ValueError("A limit of sessions needs the repository of sessions and a cache.")
        self._users = users
        self._refresh_tokens = refresh_tokens
        self._reset_codes = reset_codes
        self._secret = jwt_secret
        self._issuer = jwt_issuer
        self._access_ttl = access_ttl_seconds
        self._refresh_ttl = refresh_ttl_seconds
        self._lockout_attempts = lockout_attempts
        self._lockout_seconds = lockout_seconds
        self._reset_ttl = reset_code_ttl_seconds
        self._password_min_length = password_min_length
        self._mail_sender = mail_sender
        self._reset_subject = reset_mail_subject
        self._cost = password_cost
        self._session_cache = session_cache_seconds
        self._open_sessions: dict[str, float] = {}
        self._clock = clock
        self._decoy_hash: str | None = None
        self._reset_digits = reset_code_digits
        self._reset_mail = reset_mail
        self._sessions = sessions
        self._sessions_per_kind = sessions_per_kind
        self._session_limit = session_limit
        self._session_max = session_max_seconds
        self._challenge_seconds = challenge_seconds
        self._cache = cache

    def use_reset_mail(self, reset_mail: ResetMail) -> None:
        self._reset_mail = reset_mail

    def use_session_limit(self, session_limit: SessionLimit) -> None:
        self._session_limit = session_limit

    async def _limit_of(self, username: str, kind: str) -> int:
        """The sessions of that kind this user may have open; 0 is no limit."""
        if self._sessions_per_kind <= 0 or self._session_limit is None:
            return self._sessions_per_kind
        return await self._session_limit(username, kind)

    async def _hash(self, password: str) -> str:
        return await asyncio.to_thread(hash_password, password, self._cost)

    async def _verify(self, password: str, encoded: str) -> bool:
        return await asyncio.to_thread(verify_password, password, encoded)

    async def _decoy(self) -> str:
        if self._decoy_hash is None:
            self._decoy_hash = await self._hash(secrets.token_urlsafe(16))
        return self._decoy_hash

    def _check_password(self, password: str) -> None:
        if len(password) < self._password_min_length:
            raise _error(
                status.HTTP_400_BAD_REQUEST,
                "INVALID_PASSWORD",
                f"La contraseña debe tener al menos {self._password_min_length} caracteres.",
            )
        if len(password) > MAX_PASSWORD_LENGTH:
            raise _error(
                status.HTTP_400_BAD_REQUEST,
                "INVALID_PASSWORD",
                f"La contraseña no puede pasar de {MAX_PASSWORD_LENGTH} caracteres.",
            )

    def check_new_password(self, *, password: str) -> None:
        self._check_password(password)

    async def _user(self, login: str) -> IdentityUser | None:
        normalized = _normalized(login)
        if not normalized:
            return None
        return await self._users.get_by_index("username", normalized)

    async def _require_user(self, username: str) -> IdentityUser:
        user = await self._user(username)
        if user is None:
            raise _not_found()
        return user

    def _encode(self, payload: dict[str, Any]) -> str:
        import jwt

        return str(jwt.encode(payload, self._secret, algorithm=ALGORITHM))

    def _decode(self, token: str, token_use: str) -> dict[str, Any]:
        import jwt

        try:
            payload = jwt.decode(
                token,
                key=self._secret,
                algorithms=[ALGORITHM],
                issuer=self._issuer,
                options=DECODE_OPTIONS,
            )
        except jwt.PyJWTError as exc:
            raise _invalid_token() from exc
        if payload.get("token_use") != token_use:
            raise _invalid_token()
        if float(payload["exp"]) <= self._clock():
            raise _invalid_token()
        return payload

    def _claims(self, user: IdentityUser, now: float, session_id: str) -> dict[str, Any]:
        return {
            "sub": user.username,
            "username": user.username,
            "email": user.email,
            "roles": _role_list(user.roles),
            "sid": session_id,
            "iss": self._issuer,
            "iat": int(now),
            "exp": int(now) + self._access_ttl,
        }

    async def _issue(
        self, user: IdentityUser, session_id: str, *, tracked: bool = False, ends_at: float | None = None
    ) -> tuple[str, str, str, str]:
        now = self._clock()
        claims = self._claims(user, now, session_id)
        access = self._encode({**claims, "token_use": ACCESS, "jti": uuid4().hex})
        identity = self._encode(
            {
                **claims,
                "token_use": ID,
                "jti": uuid4().hex,
                "given_name": user.given_name,
                "family_name": user.family_name,
            }
        )
        jti = uuid4().hex
        expires_at = now + self._refresh_ttl
        if ends_at is not None:
            expires_at = min(expires_at, ends_at)
        payload = {
            "sub": user.username,
            "sid": session_id,
            "iss": self._issuer,
            "iat": int(now),
            "exp": int(expires_at),
            "token_use": REFRESH,
            "jti": jti,
        }
        refresh = self._encode({**payload, "tracked": True} if tracked else payload)
        await self._refresh_tokens.add(
            IdentityRefreshToken(
                jti=jti, username=user.username, family_id=session_id, issued_at=now, expires_at=expires_at
            )
        )
        return access, identity, refresh, jti

    async def _tokens_of(self, criteria: dict[str, Any]) -> list[IdentityRefreshToken]:
        return list(await self._refresh_tokens.list_by_fields(criteria, limit=None))

    def _forget_session(self, session_id: str) -> None:
        self._open_sessions.pop(session_id, None)

    def _remember_session(self, session_id: str, now: float) -> None:
        if self._session_cache <= 0:
            return
        if len(self._open_sessions) >= MAX_CACHED_SESSIONS:
            self._open_sessions = {key: until for key, until in self._open_sessions.items() if until > now}
        if len(self._open_sessions) >= MAX_CACHED_SESSIONS:
            self._open_sessions.clear()
        self._open_sessions[session_id] = now + self._session_cache

    async def _session_open(self, payload: dict[str, Any]) -> bool:
        session_id = str(payload.get("sid") or "")
        if not session_id:
            return False
        now = self._clock()
        if self._open_sessions.get(session_id, 0.0) > now:
            return True
        rows = await self._tokens_of({"family_id": session_id, "username": str(payload["sub"])})
        if not any(row.revoked_at is None and row.expires_at > now for row in rows):
            self._forget_session(session_id)
            return False
        self._remember_session(session_id, now)
        return True

    async def verify_access_token(self, *, access_token: str) -> dict[str, Any]:
        payload = self._decode(access_token, ACCESS)
        if not await self._session_open(payload):
            raise _invalid_token(SESSION_CLOSED)
        return payload

    async def _revoke(self, rows: list[IdentityRefreshToken]) -> None:
        now = self._clock()
        for row in rows:
            self._forget_session(row.family_id)
            if row.revoked_at is None:
                row.revoked_at = now
                await self._refresh_tokens.update(row)

    async def _session_rows(self, username: str) -> list[IdentitySession]:
        if self._sessions is None:
            return []
        return list(await self._sessions.list_by_fields({"username": username}, limit=None))

    async def _session_row(self, username: str, session_id: str) -> IdentitySession | None:
        if self._sessions is None or not session_id:
            return None
        row = await self._sessions.get_by_index("session_id", session_id)
        return row if row is not None and row.username == username else None

    async def _open_rows(self, username: str) -> list[IdentitySession]:
        """The sessions with a token that still renews, from the idlest to the last one used."""
        rows = await self._session_rows(username)
        if not rows:
            return []
        now = self._clock()
        tokens = await self._tokens_of({"username": username})
        live = {token.family_id for token in tokens if token.revoked_at is None and token.expires_at > now}
        return sorted((row for row in rows if row.session_id in live), key=_idle_order)

    async def _close(self, username: str, session_id: str) -> None:
        """The record goes first: a renewal that crosses this one finds it missing and closes itself."""
        row = await self._session_row(username, session_id)
        if row is not None:
            await self._sessions.delete(row.id)
        await self._revoke(await self._tokens_of({"family_id": session_id, "username": username}))

    async def _revoke_sessions(self, username: str) -> None:
        for row in await self._session_rows(username):
            await self._sessions.delete(row.id)
        await self._revoke(await self._tokens_of({"username": username}))

    async def _prune(self, username: str) -> None:
        now = self._clock()
        for row in await self._tokens_of({"username": username}):
            if row.expires_at <= now:
                await self._refresh_tokens.delete(row.id)
        rows = await self._session_rows(username)
        live = {row.session_id for row in await self._open_rows(username)} if rows else set()
        for row in rows:
            if row.session_id not in live:
                await self._sessions.delete(row.id)

    async def _set_password(self, user: IdentityUser, password: str) -> None:
        user.password_hash = await self._hash(password)
        user.password_changed_at = self._clock()
        user.failed_attempts = 0
        user.locked_until = 0.0
        await self._users.update(user)
        await self._revoke_sessions(user.username)

    async def sign_up_user(
        self,
        *,
        email: str,
        password: str,
        given_name: str | None = None,
        family_name: str | None = None,
        created_by: str | None = None,
    ) -> RegistrationResult:
        normalized = _normalized(email)
        local, at, domain = normalized.partition("@")
        if not local or not at or "." not in domain:
            raise _error(status.HTTP_400_BAD_REQUEST, "INVALID_EMAIL", "El correo no es válido.")
        self._check_password(password)
        password_hash = await self._hash(password)
        if await self._user(normalized) is not None:
            raise _error(status.HTTP_409_CONFLICT, "USER_EXISTS", "El usuario ya está registrado.")
        creator = _clean(created_by)
        await self._users.add(
            IdentityUser(
                username=normalized,
                email=normalized,
                password_hash=password_hash,
                created_at=self._clock(),
                given_name=_clean(given_name),
                family_name=_clean(family_name),
                created_by=creator.lower() if creator else None,
                password_changed_at=self._clock(),
            )
        )
        return RegistrationResult(
            username=normalized,
            user_confirmed=False,
            message="Cuenta creada. Queda deshabilitada hasta activación administrativa.",
        )

    async def assign_user_roles(self, *, username: str, roles: tuple[str, ...]) -> RoleAssignmentResult:
        user = await self._require_user(username)
        user.roles = _joined_roles([_normalized(role).replace(",", "") for role in roles if role.strip(" ,")])
        await self._users.update(user)
        return RoleAssignmentResult(
            username=user.username, roles=tuple(_role_list(user.roles)), message="Roles asignados correctamente."
        )

    async def ensure_roles_exist(self, *, role_codes: tuple[str, ...]) -> None:
        return None

    async def delete_roles(self, *, role_codes: tuple[str, ...]) -> None:
        removed = {_normalized(code) for code in role_codes if code.strip()}
        for user in await self._all_records():
            current = _role_list(user.roles)
            kept = [role for role in current if role not in removed]
            if kept != current:
                user.roles = _joined_roles(kept)
                await self._users.update(user)

    def _refuse_locked(self, user: IdentityUser, now: float) -> None:
        if user.locked_until > now:
            wait = max(1, int(user.locked_until - now))
            raise _error(
                status.HTTP_429_TOO_MANY_REQUESTS,
                "ACCOUNT_LOCKED",
                "Demasiados intentos fallidos. Intenta de nuevo en unos minutos.",
                headers={"Retry-After": str(wait)},
            )

    async def _check_credentials(self, *, email: str, password: str) -> IdentityUser:
        user = await self._user(email)
        if user is None:
            await self._verify(password, await self._decoy())
            raise _invalid_credentials()
        now = self._clock()
        self._refuse_locked(user, now)
        if not await self._verify(password, user.password_hash):
            await self._count_failure(user, now)
            raise _invalid_credentials()
        if not user.enabled:
            raise _disabled()
        user.failed_attempts = 0
        user.locked_until = 0.0
        user.last_login_at = now
        if needs_rehash(user.password_hash, self._cost):
            user.password_hash = await self._hash(password)
        await self._users.update(user)
        return user

    async def _count_failure(self, user: IdentityUser, now: float) -> None:
        """Without a lockout nothing is written, so a known email takes no longer than an unknown one."""
        if self._lockout_attempts <= 0:
            return
        user.failed_attempts += 1
        if user.failed_attempts >= self._lockout_attempts:
            user.locked_until = now + self._lockout_seconds
            user.failed_attempts = 0
        await self._users.update(user)

    def _session_request(
        self, user: IdentityUser, origin: SessionOrigin | None, session_token: str | None = None
    ) -> SessionRequest:
        if origin is None or self._sessions is None:
            return ANY_SESSION
        return SessionRequest(origin=origin, replaces=self._own_session(user, session_token))

    def _own_session(self, user: IdentityUser, session_token: str | None) -> str | None:
        if not session_token:
            return None
        try:
            payload = self._decode(session_token, REFRESH)
        except HTTPException:
            return None
        return str(payload.get("sid") or "") or None if payload["sub"] == user.username else None

    async def _second_step_mark(self, user: IdentityUser) -> str:
        return ""

    async def _challenge(
        self,
        user: IdentityUser,
        step: SecondFactorStep,
        request: SessionRequest,
        replacement: SessionReplacement | None = None,
    ) -> LoginChallenge:
        now = self._clock()
        challenge_id = uuid4().hex
        payload = {
            "sub": user.username,
            "iss": self._issuer,
            "iat": int(now),
            "exp": int(now) + self._challenge_seconds,
            "token_use": CHALLENGE,
            "step": step.value,
            "pwd": str(user.password_changed_at),
            "jti": challenge_id,
        }
        if request.origin is not None and self._cache is not None:
            payload["kept"] = True
            await self._cache.set(f"challenge:{challenge_id}", request.saved(), ttl_seconds=self._challenge_seconds)
        return LoginChallenge(
            token=self._encode(payload),
            step=step,
            expires_in=self._challenge_seconds,
            device_can_be_trusted=False,
            replacement=replacement,
        )

    async def _challenged(self, token: str, step: SecondFactorStep) -> AnsweredChallenge:
        try:
            payload = self._decode(token, CHALLENGE)
        except HTTPException as error:
            raise _expired_challenge() from error
        user = await self._user(str(payload["sub"]))
        if user is None or payload.get("step") != step.value or payload.get("pwd") != str(user.password_changed_at):
            raise _expired_challenge()
        if not user.enabled:
            raise _disabled()
        challenge_id = str(payload["jti"])
        if not payload.get("kept"):
            return AnsweredChallenge(user, challenge_id, ANY_SESSION)
        saved = await self._cache.get(f"challenge:{challenge_id}") if self._cache is not None else None
        if saved is None:
            raise _expired_challenge()
        return AnsweredChallenge(user, challenge_id, SessionRequest.read(saved))

    async def _open_or_ask(self, user: IdentityUser, request: SessionRequest) -> LoginStart:
        origin = request.origin
        limit = await self._limit_of(user.username, origin.kind) if origin is not None else 0
        if origin is None or limit <= 0:
            return LoginStart(login=await self._open_session(user, request))
        rows = [row for row in await self._open_rows(user.username) if row.session_id != request.replaces]
        rivals = [row for row in rows if row.kind == origin.kind]
        if len(rivals) < limit:
            return LoginStart(login=await self._open_session(user, request))
        closing, *others = rivals[: len(rivals) - limit + 1]
        leaving = {closing.session_id, *(row.session_id for row in others)}
        kept = replace(
            request,
            closing=closing.session_id,
            also_closing=tuple(row.session_id for row in others),
            mark=await self._second_step_mark(user),
        )
        replacement = SessionReplacement(
            origin=origin,
            closing=_open_session_view(closing),
            staying=tuple(_open_session_view(row) for row in reversed(rows) if row.session_id not in leaving),
            also_closing=tuple(_open_session_view(row) for row in others),
        )
        return LoginStart(challenge=await self._challenge(user, SecondFactorStep.SESSION, kept, replacement))

    async def _open_session(self, user: IdentityUser, request: SessionRequest = ANY_SESSION) -> LoginResult:
        await self._prune(user.username)
        if request.replaces is not None:
            await self._close(user.username, request.replaces)
        session_id, origin, ends_at = uuid4().hex, request.origin, None
        if origin is not None and self._session_max > 0:
            ends_at = self._clock() + self._session_max
        access, identity, refresh, _ = await self._issue(
            user, session_id, tracked=origin is not None, ends_at=ends_at
        )
        if origin is not None:
            await self._track(user.username, session_id, origin, ends_at)
        return LoginResult(
            access_token=access,
            id_token=identity,
            refresh_token=refresh,
            expires_in=self._access_ttl,
            token_type="Bearer",
        )

    async def _track(self, username: str, session_id: str, origin: SessionOrigin, ends_at: float | None) -> None:
        """Records the session and then closes the spare ones, so of two logins at once the last sees both."""
        now = self._clock()
        others = [row for row in await self._open_rows(username) if row.kind == origin.kind]
        newest = max((row.last_used_at for row in others), default=0.0)
        await self._sessions.add(
            IdentitySession(
                session_id=session_id,
                username=username,
                kind=origin.kind,
                device=origin.device,
                place=origin.place,
                started_at=now,
                last_used_at=max(now, newest + NEWER_BY_SECONDS),
                ends_at=ends_at,
            )
        )
        limit = await self._limit_of(username, origin.kind)
        if limit <= 0:
            return
        open_now = [row for row in await self._open_rows(username) if row.kind == origin.kind]
        for row in open_now[:-limit]:
            await self._close(username, row.session_id)

    async def authenticate_user(
        self, *, email: str, password: str, origin: SessionOrigin | None = None
    ) -> LoginResult:
        started = await self.start_login(email=email, password=password, origin=origin)
        if started.login is None:
            raise _replacement_required()
        return started.login

    async def start_login(
        self,
        *,
        email: str,
        password: str,
        device_token: str | None = None,
        origin: SessionOrigin | None = None,
        session_token: str | None = None,
    ) -> LoginStart:
        user = await self._check_credentials(email=email, password=password)
        return await self._first_step(user, self._session_request(user, origin, session_token), device_token)

    async def _first_step(self, user: IdentityUser, request: SessionRequest, device_token: str | None) -> LoginStart:
        return await self._open_or_ask(user, request)

    async def _second_factor_applies(self, user: IdentityUser) -> bool:
        return False

    async def _trusted_user(self, username: str) -> IdentityUser:
        user = await self._user(username)
        if user is None:
            raise _invalid_credentials()
        self._refuse_locked(user, self._clock())
        if not user.enabled:
            raise _disabled()
        return user

    async def _mark_login(self, user: IdentityUser) -> None:
        user.failed_attempts = 0
        user.locked_until = 0.0
        user.last_login_at = self._clock()
        await self._users.update(user)

    async def start_trusted_login(
        self,
        *,
        username: str,
        device_token: str | None = None,
        origin: SessionOrigin | None = None,
        session_token: str | None = None,
    ) -> LoginStart:
        user = await self._trusted_user(username)
        await self._mark_login(user)
        return await self._first_step(user, self._session_request(user, origin, session_token), device_token)

    async def open_trusted_session(self, *, username: str, origin: SessionOrigin | None = None) -> LoginResult:
        user = await self._trusted_user(username)
        if await self._second_factor_applies(user):
            raise _second_factor_required()
        await self._mark_login(user)
        started = await self._open_or_ask(user, self._session_request(user, origin))
        if started.login is None:
            raise _replacement_required()
        return started.login

    async def replace_session(self, *, challenge_token: str) -> SecondFactorLogin:
        answered = await self._challenged(challenge_token, SecondFactorStep.SESSION)
        user, request = answered.user, answered.request
        if request.closing is None or request.mark != await self._second_step_mark(user):
            raise _expired_challenge()
        taken = await self._cache.increment(f"taken:{answered.challenge_id}", ttl_seconds=self._challenge_seconds)
        if taken != 1:
            raise _expired_challenge()
        await self._cache.delete(f"challenge:{answered.challenge_id}")
        for session_id in (request.closing, *request.also_closing):
            await self._close(user.username, session_id)
        return await self._entered(user, await self._open_session(user, request), request)

    async def _entered(self, user: IdentityUser, login: LoginResult, request: SessionRequest) -> SecondFactorLogin:
        return SecondFactorLogin(login=login)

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
        await self.change_password(
            access_token=access_token, current_password=current_password, new_password=new_password
        )
        user = await self._require_user(str(payload["sub"]))
        return SecondFactorLogin(login=await self._open_session(user, self._session_request(user, origin)))

    async def list_sessions(self, *, username: str) -> tuple[OpenSession, ...]:
        rows = await self._open_rows(_normalized(username))
        return tuple(_open_session_view(row) for row in reversed(rows))

    async def close_session(self, *, username: str, session_id: str) -> bool:
        owner = _normalized(username)
        if session_id not in {row.session_id for row in await self._open_rows(owner)}:
            return False
        await self._close(owner, session_id)
        return True

    async def refresh_tokens(self, *, refresh_token: str, login: str | None = None) -> RefreshTokensResult:
        payload = self._decode(refresh_token, REFRESH)
        stored = await self._refresh_tokens.get_by_index("jti", str(payload.get("jti", "")))
        if stored is None or stored.username != payload["sub"]:
            raise _invalid_token("Refresh token inválido.")
        if stored.revoked_at is not None and stored.replaced_by is not None:
            await self._close(stored.username, stored.family_id)
            raise _error(status.HTTP_401_UNAUTHORIZED, "REFRESH_TOKEN_REUSED", "La sesión se cerró por seguridad.")
        if stored.revoked_at is not None:
            raise _invalid_token("La sesión ya se cerró.")
        if stored.expires_at <= self._clock():
            raise _invalid_token()
        user = await self._user(stored.username)
        if user is None:
            raise _invalid_token("Refresh token inválido.")
        if not user.enabled:
            raise _disabled()
        tracked = payload.get("tracked") is True and self._sessions is not None
        row = await self._session_row(user.username, stored.family_id) if tracked else None
        if tracked and row is None:
            raise _invalid_token(SESSION_CLOSED)
        access, identity, refresh, jti = await self._issue(
            user, stored.family_id, tracked=tracked, ends_at=row.ends_at if row is not None else None
        )
        stored.revoked_at = self._clock()
        stored.replaced_by = jti
        await self._refresh_tokens.update(stored)
        if row is not None:
            await self._note_use(row)
        return RefreshTokensResult(
            access_token=access,
            id_token=identity,
            refresh_token=refresh,
            expires_in=self._access_ttl,
            token_type="Bearer",
        )

    async def _note_use(self, row: IdentitySession) -> None:
        current = await self._session_row(row.username, row.session_id)
        if current is None:
            await self._revoke(await self._tokens_of({"family_id": row.session_id, "username": row.username}))
            raise _invalid_token(SESSION_CLOSED)
        current.last_used_at = self._clock()
        await self._sessions.update(current)

    async def logout(
        self,
        *,
        refresh_token: str | None = None,
        access_token: str | None = None,
        login: str | None = None,
    ) -> LogoutResult:
        if refresh_token:
            payload = self._decode(refresh_token, REFRESH)
        elif access_token:
            payload = self._decode(access_token, ACCESS)
        else:
            raise _error(status.HTTP_400_BAD_REQUEST, "INVALID_REQUEST", "Falta el token de la sesión.")
        session_id = str(payload.get("sid", ""))
        if session_id:
            await self._close(str(payload["sub"]), session_id)
        return LogoutResult(message="Sesión cerrada correctamente.")

    async def set_user_enabled(self, *, username: str, enabled: bool) -> UserStatusUpdateResult:
        user = await self._require_user(username)
        user.enabled = enabled
        await self._users.update(user)
        if not enabled:
            await self._revoke_sessions(user.username)
        return UserStatusUpdateResult(
            username=user.username,
            enabled=enabled,
            message="Cuenta activada correctamente." if enabled else "Cuenta deshabilitada correctamente.",
        )

    async def delete_user(self, *, username: str) -> None:
        user = await self._require_user(username)
        for session in await self._session_rows(user.username):
            await self._sessions.delete(session.id)
        for row in await self._tokens_of({"username": user.username}):
            self._forget_session(row.family_id)
            await self._refresh_tokens.delete(row.id)
        for code in await self._codes_of(user.username):
            await self._reset_codes.delete(code.id)
        await self._users.delete(user.id)

    async def reset_user_password(self, *, username: str) -> PasswordResetResult:
        user = await self._require_user(username)
        temporary = secrets.token_urlsafe(12)
        await self._set_password(user, temporary)
        return PasswordResetResult(
            username=user.username,
            message="Contraseña restablecida. Se entrega una clave temporal.",
            temporary_password=temporary,
        )

    async def change_password(
        self,
        *,
        access_token: str,
        current_password: str,
        new_password: str,
    ) -> PasswordChangeResult:
        payload = await self.verify_access_token(access_token=access_token)
        user = await self._user(str(payload["sub"]))
        if user is None:
            raise _invalid_token()
        if not await self._verify(current_password, user.password_hash):
            raise _wrong_current_password()
        self._check_password(new_password)
        if new_password == current_password:
            raise _error(
                status.HTTP_400_BAD_REQUEST, "INVALID_PASSWORD", "La contraseña nueva debe ser distinta de la actual."
            )
        await self._set_password(user, new_password)
        return PasswordChangeResult(message="Contraseña actualizada correctamente.")

    async def confirm_credentials(self, *, username: str, password: str, code: str = "") -> None:
        user = await self._require_user(username)
        if not await self._verify(password, user.password_hash):
            raise _wrong_current_password()

    async def _codes_of(self, username: str) -> list[IdentityResetCode]:
        return list(await self._reset_codes.list_by_fields({"username": username}, limit=None))

    def _keyed_digest(self, *parts: str) -> str:
        return hmac.new(self._secret.encode(), "\0".join(parts).encode(), hashlib.sha256).hexdigest()

    def _reset_key(self, username: str) -> str:
        return f"reset:{self._keyed_digest('reset-attempts', username)}"

    def _new_reset_code(self) -> str:
        if self._reset_digits <= 0:
            return secrets.token_urlsafe(24)
        return f"{secrets.randbelow(10**self._reset_digits):0{self._reset_digits}d}"

    def _reset_digest(self, username: str, code: str) -> str:
        given = "".join(code.split())
        return self._keyed_digest("reset-code", username, given) if self._reset_digits > 0 else _code_digest(given)

    def _reset_message(self, email: str, code: str) -> MailMessage:
        minutes = max(1, self._reset_ttl // 60)
        if self._reset_mail is not None:
            return self._reset_mail(email, code, minutes)
        return MailMessage(
            subject=self._reset_subject,
            to=email,
            text=f"Código para restablecer la contraseña: {code}\nVence en {minutes} minutos.",
        )

    async def request_password_reset_code(self, *, login: str) -> PasswordResetCodeRequestResult:
        user = await self._user(login)
        if user is None or not user.enabled or self._mail_sender is None:
            return PasswordResetCodeRequestResult(message=RESET_MESSAGE)
        for code in await self._codes_of(user.username):
            await self._reset_codes.delete(code.id)
        if self._reset_digits > 0 and self._cache is not None:
            await self._cache.delete(self._reset_key(user.username))
        code = self._new_reset_code()
        await self._reset_codes.add(
            IdentityResetCode(
                username=user.username,
                code_hash=self._reset_digest(user.username, code),
                expires_at=self._clock() + self._reset_ttl,
            )
        )
        await self._mail_sender.send(self._reset_message(user.email, code))
        return PasswordResetCodeRequestResult(message=RESET_MESSAGE)

    async def confirm_password_reset(
        self,
        *,
        username: str,
        confirmation_code: str,
        new_password: str,
    ) -> PasswordResetConfirmResult:
        self._check_password(new_password)
        owner = _normalized(username)
        user = await self._user(owner)
        codes = await self._codes_of(owner)
        stored = codes[0] if user is not None and codes else None
        digest = self._reset_digest(owner, confirmation_code)
        if self._reset_digits > 0 and self._cache is not None:
            await self._check_counted_code(owner, stored, digest, self._cache)
        else:
            await self._check_stored_code(stored, digest)
        await self._reset_codes.delete(stored.id)
        await self._set_password(user, new_password)
        return PasswordResetConfirmResult(message="Contraseña actualizada correctamente.")

    async def _check_counted_code(
        self, owner: str, stored: IdentityResetCode | None, digest: str, cache: Cache
    ) -> None:
        """Counts before comparing, and spends the same work with and without an account."""
        key = self._reset_key(owner)
        tries = await cache.increment(key, ttl_seconds=self._reset_ttl)
        expected = stored.code_hash if stored is not None else self._keyed_digest("reset-code", owner)
        matches = hmac.compare_digest(expected, digest)
        if stored is None or not matches or tries > MAX_RESET_ATTEMPTS or stored.expires_at <= self._clock():
            raise _invalid_reset()
        await cache.delete(key)

    async def _check_stored_code(self, stored: IdentityResetCode | None, digest: str) -> None:
        if stored is None:
            raise _invalid_reset()
        if stored.expires_at <= self._clock() or stored.attempts >= MAX_RESET_ATTEMPTS:
            await self._reset_codes.delete(stored.id)
            raise _invalid_reset()
        if not hmac.compare_digest(stored.code_hash, digest):
            stored.attempts += 1
            await self._reset_codes.update(stored)
            raise _invalid_reset()

    async def resolve_email_from_access_token(self, *, access_token: str) -> str | None:
        try:
            payload = self._decode(access_token, ACCESS)
        except HTTPException:
            return None
        return _clean(payload.get("email"))

    async def resolve_username_from_access_token(self, *, access_token: str) -> str | None:
        try:
            payload = self._decode(access_token, ACCESS)
        except HTTPException:
            return None
        return _clean(payload.get("sub"))

    async def _all_records(self) -> list[IdentityUser]:
        records: list[IdentityUser] = []
        offset = 0
        while True:
            page = list(await self._users.list(offset=offset, limit=PAGE, sort_by="username"))
            records.extend(page)
            if len(page) < PAGE:
                return records
            offset += PAGE

    @staticmethod
    def _registered(user: IdentityUser) -> RegisteredUserResult:
        return RegisteredUserResult(
            username=user.username,
            email=user.email,
            given_name=user.given_name,
            family_name=user.family_name,
            created_by=user.created_by,
            enabled=user.enabled,
            roles=tuple(_role_list(user.roles)),
        )

    async def list_all_users(self) -> tuple[RegisteredUserResult, ...]:
        users = [self._registered(user) for user in await self._all_records()]
        return tuple(sorted(users, key=_by_username))

    async def list_users(self, *, page: int, page_size: int, roles: tuple[str, ...] = ()) -> RegisteredUsersPageResult:
        wanted = {_normalized(role) for role in roles if role.strip()}
        users = [user for user in await self.list_all_users() if not wanted or wanted.intersection(user.roles)]
        start = (page - 1) * page_size
        return RegisteredUsersPageResult(
            page=page,
            page_size=page_size,
            total=len(users),
            users=tuple(users[start : start + page_size]),
        )
