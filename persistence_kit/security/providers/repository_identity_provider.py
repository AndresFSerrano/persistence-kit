import asyncio
import hashlib
import hmac
import secrets
import time
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

from fastapi import HTTPException, status

from persistence_kit.contracts.repository import Repository
from persistence_kit.mail.contracts import MailSender
from persistence_kit.mail.message import MailMessage
from persistence_kit.security.identity_records import IdentityRefreshToken, IdentityResetCode, IdentityUser
from persistence_kit.security.passwords import DEFAULT_SCRYPT_COST, ScryptCost, hash_password, needs_rehash, verify_password
from persistence_kit.security.ports import IdentityProvider
from persistence_kit.security.registration import (
    LoginResult,
    LogoutResult,
    PasswordChangeResult,
    PasswordResetCodeRequestResult,
    PasswordResetConfirmResult,
    PasswordResetResult,
    RefreshTokensResult,
    RegisteredUserResult,
    RegisteredUsersPageResult,
    RegistrationResult,
    RoleAssignmentResult,
    UserStatusUpdateResult,
)

ACCESS = "access"
ID = "id"
REFRESH = "refresh"
ALGORITHM = "HS256"
MIN_SECRET_LENGTH = 32
MAX_PASSWORD_LENGTH = 512
MAX_RESET_ATTEMPTS = 5
MAX_CACHED_SESSIONS = 4096
PAGE = 200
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
    ) -> None:
        if len(jwt_secret) < MIN_SECRET_LENGTH:
            raise ValueError(f"The signing secret needs at least {MIN_SECRET_LENGTH} characters.")
        if session_cache_seconds < 0:
            raise ValueError("The session cache cannot last a negative time.")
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

    async def _issue(self, user: IdentityUser, session_id: str) -> tuple[str, str, str, str]:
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
        refresh = self._encode(
            {
                "sub": user.username,
                "sid": session_id,
                "iss": self._issuer,
                "iat": int(now),
                "exp": int(expires_at),
                "token_use": REFRESH,
                "jti": jti,
            }
        )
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

    async def _revoke_sessions(self, username: str) -> None:
        await self._revoke(await self._tokens_of({"username": username}))

    async def _prune(self, username: str) -> None:
        now = self._clock()
        for row in await self._tokens_of({"username": username}):
            if row.expires_at <= now:
                await self._refresh_tokens.delete(row.id)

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
        if await self._user(normalized) is not None:
            raise _error(status.HTTP_409_CONFLICT, "USER_EXISTS", "El usuario ya está registrado.")
        creator = _clean(created_by)
        await self._users.add(
            IdentityUser(
                username=normalized,
                email=normalized,
                password_hash=await self._hash(password),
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

    async def _check_credentials(self, *, email: str, password: str) -> IdentityUser:
        user = await self._user(email)
        if user is None:
            await self._verify(password, await self._decoy())
            raise _invalid_credentials()
        now = self._clock()
        if user.locked_until > now:
            wait = max(1, int(user.locked_until - now))
            raise _error(
                status.HTTP_429_TOO_MANY_REQUESTS,
                "ACCOUNT_LOCKED",
                "Demasiados intentos fallidos. Intenta de nuevo en unos minutos.",
                headers={"Retry-After": str(wait)},
            )
        if not await self._verify(password, user.password_hash):
            user.failed_attempts += 1
            if self._lockout_attempts > 0 and user.failed_attempts >= self._lockout_attempts:
                user.locked_until = now + self._lockout_seconds
                user.failed_attempts = 0
            await self._users.update(user)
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

    async def _open_session(self, user: IdentityUser) -> LoginResult:
        await self._prune(user.username)
        access, identity, refresh, _ = await self._issue(user, uuid4().hex)
        return LoginResult(
            access_token=access,
            id_token=identity,
            refresh_token=refresh,
            expires_in=self._access_ttl,
            token_type="Bearer",
        )

    async def authenticate_user(self, *, email: str, password: str) -> LoginResult:
        return await self._open_session(await self._check_credentials(email=email, password=password))

    async def refresh_tokens(self, *, refresh_token: str, login: str | None = None) -> RefreshTokensResult:
        payload = self._decode(refresh_token, REFRESH)
        stored = await self._refresh_tokens.get_by_index("jti", str(payload.get("jti", "")))
        if stored is None or stored.username != payload["sub"]:
            raise _invalid_token("Refresh token inválido.")
        if stored.revoked_at is not None and stored.replaced_by is not None:
            await self._revoke(await self._tokens_of({"family_id": stored.family_id}))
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
        access, identity, refresh, jti = await self._issue(user, stored.family_id)
        stored.revoked_at = self._clock()
        stored.replaced_by = jti
        await self._refresh_tokens.update(stored)
        return RefreshTokensResult(
            access_token=access,
            id_token=identity,
            refresh_token=refresh,
            expires_in=self._access_ttl,
            token_type="Bearer",
        )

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
            await self._revoke(await self._tokens_of({"family_id": session_id, "username": payload["sub"]}))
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
            raise _error(status.HTTP_400_BAD_REQUEST, "INVALID_CURRENT_PASSWORD", "La contraseña actual no coincide.")
        self._check_password(new_password)
        if new_password == current_password:
            raise _error(
                status.HTTP_400_BAD_REQUEST, "INVALID_PASSWORD", "La contraseña nueva debe ser distinta de la actual."
            )
        await self._set_password(user, new_password)
        return PasswordChangeResult(message="Contraseña actualizada correctamente.")

    async def _codes_of(self, username: str) -> list[IdentityResetCode]:
        return list(await self._reset_codes.list_by_fields({"username": username}, limit=None))

    async def request_password_reset_code(self, *, login: str) -> PasswordResetCodeRequestResult:
        user = await self._user(login)
        if user is None or not user.enabled or self._mail_sender is None:
            return PasswordResetCodeRequestResult(message=RESET_MESSAGE)
        for code in await self._codes_of(user.username):
            await self._reset_codes.delete(code.id)
        code = secrets.token_urlsafe(24)
        await self._reset_codes.add(
            IdentityResetCode(
                username=user.username,
                code_hash=_code_digest(code),
                expires_at=self._clock() + self._reset_ttl,
            )
        )
        minutes = max(1, self._reset_ttl // 60)
        await self._mail_sender.send(
            MailMessage(
                subject=self._reset_subject,
                to=user.email,
                text=f"Código para restablecer la contraseña: {code}\nVence en {minutes} minutos.",
            )
        )
        return PasswordResetCodeRequestResult(message=RESET_MESSAGE)

    async def confirm_password_reset(
        self,
        *,
        username: str,
        confirmation_code: str,
        new_password: str,
    ) -> PasswordResetConfirmResult:
        user = await self._user(username)
        codes = await self._codes_of(user.username) if user is not None else []
        if user is None or not codes:
            raise _invalid_reset()
        stored = codes[0]
        if stored.expires_at <= self._clock() or stored.attempts >= MAX_RESET_ATTEMPTS:
            await self._reset_codes.delete(stored.id)
            raise _invalid_reset()
        if not hmac.compare_digest(stored.code_hash, _code_digest(confirmation_code)):
            stored.attempts += 1
            await self._reset_codes.update(stored)
            raise _invalid_reset()
        self._check_password(new_password)
        await self._reset_codes.delete(stored.id)
        await self._set_password(user, new_password)
        return PasswordResetConfirmResult(message="Contraseña actualizada correctamente.")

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
