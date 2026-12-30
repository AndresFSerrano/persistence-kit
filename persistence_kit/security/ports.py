import base64
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:
    from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey


from persistence_kit.security.registration import (
    LoginResult,
    LoginStart,
    LogoutResult,
    OpenSession,
    PasswordChangeResult,
    PasswordResetCodeRequestResult,
    PasswordResetConfirmResult,
    PasswordResetResult,
    RegisteredUserResult,
    RegisteredUsersPageResult,
    RefreshTokensResult,
    RegistrationResult,
    RoleAssignmentResult,
    SecondFactorEnrollment,
    SecondFactorLogin,
    SecondFactorStatus,
    SessionOrigin,
    UserStatusUpdateResult,
)
class IdentityProvider(Protocol):
    async def sign_up_user(
        self,
        *,
        email: str,
        password: str,
        given_name: str | None = None,
        family_name: str | None = None,
        created_by: str | None = None,
    ) -> RegistrationResult: ...

    async def assign_user_roles(
        self,
        *,
        username: str,
        roles: tuple[str, ...],
    ) -> RoleAssignmentResult: ...

    async def ensure_roles_exist(
        self,
        *,
        role_codes: tuple[str, ...],
    ) -> None: ...

    async def delete_roles(
        self,
        *,
        role_codes: tuple[str, ...],
    ) -> None: ...

    async def authenticate_user(
        self,
        *,
        email: str,
        password: str,
    ) -> LoginResult: ...

    async def set_user_enabled(
        self,
        *,
        username: str,
        enabled: bool,
    ) -> UserStatusUpdateResult: ...

    async def delete_user(
        self,
        *,
        username: str,
    ) -> None: ...

    async def reset_user_password(
        self,
        *,
        username: str,
    ) -> PasswordResetResult: ...

    async def refresh_tokens(
        self,
        *,
        refresh_token: str,
        login: str | None = None,
    ) -> RefreshTokensResult: ...

    async def change_password(
        self,
        *,
        access_token: str,
        current_password: str,
        new_password: str,
    ) -> PasswordChangeResult: ...

    async def logout(
        self,
        *,
        refresh_token: str | None = None,
        access_token: str | None = None,
        login: str | None = None,
    ) -> LogoutResult: ...

    async def request_password_reset_code(
        self,
        *,
        login: str,
    ) -> PasswordResetCodeRequestResult: ...

    async def confirm_password_reset(
        self,
        *,
        username: str,
        confirmation_code: str,
        new_password: str,
    ) -> PasswordResetConfirmResult: ...

    async def resolve_email_from_access_token(
        self,
        *,
        access_token: str,
    ) -> str | None: ...

    async def resolve_username_from_access_token(
        self,
        *,
        access_token: str,
    ) -> str | None: ...

    async def list_users(
        self,
        *,
        page: int,
        page_size: int,
        roles: tuple[str, ...] = (),
    ) -> RegisteredUsersPageResult: ...

    async def list_all_users(self) -> tuple[RegisteredUserResult, ...]: ...


@runtime_checkable
class SessionProvider(IdentityProvider, Protocol):
    async def start_login(
        self,
        *,
        email: str,
        password: str,
        device_token: str | None = None,
        origin: SessionOrigin | None = None,
        session_token: str | None = None,
    ) -> LoginStart: ...

    async def replace_session(self, *, challenge_token: str) -> SecondFactorLogin: ...

    async def change_own_password(
        self,
        *,
        access_token: str,
        current_password: str,
        new_password: str,
        device_token: str | None = None,
        origin: SessionOrigin | None = None,
    ) -> SecondFactorLogin: ...

    async def list_sessions(self, *, username: str) -> tuple[OpenSession, ...]: ...

    async def close_session(self, *, username: str, session_id: str) -> bool: ...

    def check_new_password(self, *, password: str) -> None: ...


class SecondFactorProvider(SessionProvider, Protocol):
    async def start_enrollment(
        self, *, challenge_token: str, kept_token: str | None = None
    ) -> SecondFactorEnrollment: ...

    async def confirm_enrollment(
        self,
        *,
        challenge_token: str,
        code: str,
        trust_device: bool = False,
        kept_token: str | None = None,
    ) -> SecondFactorLogin: ...

    async def complete_login(
        self,
        *,
        challenge_token: str,
        code: str,
        trust_device: bool = False,
    ) -> SecondFactorLogin: ...

    async def second_factor_status(self, *, username: str) -> SecondFactorStatus: ...

    async def enrolled_usernames(self, *, usernames: tuple[str, ...]) -> frozenset[str]: ...

    async def confirm_second_factor(self, *, username: str, code: str) -> None: ...

    async def renew_recovery_codes(self, *, username: str, code: str) -> tuple[str, ...]: ...

    async def release_second_factor(self, *, username: str, code: str) -> None: ...

    async def reset_second_factor(self, *, username: str) -> bool: ...


@runtime_checkable
class TrustedSessionOpener(Protocol):
    async def open_trusted_session(self, *, username: str, origin: SessionOrigin | None = None) -> LoginResult: ...


@runtime_checkable
class TrustedLoginStarter(Protocol):
    async def start_trusted_login(
        self,
        *,
        username: str,
        device_token: str | None = None,
        origin: SessionOrigin | None = None,
        session_token: str | None = None,
    ) -> LoginStart: ...

    async def confirm_credentials(self, *, username: str, password: str, code: str = "") -> None: ...


class TokenVerifier(Protocol):
    def verify(self, token: str) -> dict[str, Any]: ...


class SessionVerifier(Protocol):
    async def verify(self, token: str) -> dict[str, Any]: ...


class KeyProvider(Protocol):

    async def unwrap_key(self, wrapped: bytes) -> bytes: ...

    async def public_key(self) -> "RSAPublicKey": ...


async def public_key_der_b64(provider: KeyProvider) -> str:
    from cryptography.hazmat.primitives import serialization

    public_key = await provider.public_key()
    der = public_key.public_bytes(
        serialization.Encoding.DER,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return base64.b64encode(der).decode("ascii")
