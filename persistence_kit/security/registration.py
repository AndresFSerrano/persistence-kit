from dataclasses import dataclass
from enum import StrEnum

from persistence_kit.api.exceptions import ValidationException


@dataclass(frozen=True)
class RegistrationResult:
    username: str
    user_confirmed: bool
    message: str


@dataclass(frozen=True)
class RoleAssignmentResult:
    username: str
    roles: tuple[str, ...]
    message: str


@dataclass(frozen=True)
class UserStatusUpdateResult:
    username: str
    enabled: bool
    message: str


@dataclass(frozen=True)
class LoginResult:
    access_token: str
    id_token: str | None
    refresh_token: str | None
    expires_in: int | None
    token_type: str | None


class SecondFactorStep(StrEnum):
    ENROLL = "enroll"
    VERIFY = "verify"
    SESSION = "session"


@dataclass(frozen=True)
class SessionOrigin:
    """Where a session is opened from. `kind` is a word of the application, such as phone."""

    kind: str
    device: str
    place: str | None = None


@dataclass(frozen=True)
class OpenSession:
    session_id: str
    kind: str
    device: str
    place: str | None
    started_at: float
    last_used_at: float
    ends_at: float | None = None


@dataclass(frozen=True)
class SessionReplacement:
    """The session that has to close for a new one from `origin`, and the ones that stay open.

    `also_closing` has more only when the limit went down with sessions already open.
    """

    origin: SessionOrigin
    closing: OpenSession
    staying: tuple[OpenSession, ...] = ()
    also_closing: tuple[OpenSession, ...] = ()


@dataclass(frozen=True)
class LoginChallenge:
    token: str
    step: SecondFactorStep
    expires_in: int
    device_can_be_trusted: bool
    replacement: SessionReplacement | None = None


@dataclass(frozen=True)
class LoginStart:
    login: LoginResult | None = None
    challenge: LoginChallenge | None = None


@dataclass(frozen=True)
class SecondFactorEnrollment:
    """The key to link, and the token that keeps it if the same browser starts over."""

    secret: str
    uri: str
    kept_token: str
    kept_seconds: int


@dataclass(frozen=True)
class SecondFactorLogin:
    """The session, or the `challenge` still to solve when the limit of sessions is full."""

    login: LoginResult | None = None
    recovery_codes: tuple[str, ...] = ()
    recovery_codes_left: int = 0
    device_token: str | None = None
    challenge: LoginChallenge | None = None


@dataclass(frozen=True)
class SecondFactorStatus:
    enrolled: bool
    enrolled_at: float | None = None
    recovery_codes_left: int = 0


@dataclass(frozen=True)
class RefreshTokensResult:
    access_token: str
    id_token: str | None
    refresh_token: str | None
    expires_in: int | None
    token_type: str | None


@dataclass(frozen=True)
class LogoutResult:
    message: str


@dataclass(frozen=True)
class PasswordResetCodeRequestResult:
    message: str


@dataclass(frozen=True)
class PasswordResetConfirmResult:
    message: str


@dataclass(frozen=True)
class PasswordResetResult:
    username: str
    message: str
    temporary_password: str | None = None


@dataclass(frozen=True)
class PasswordChangeResult:
    message: str


@dataclass(frozen=True)
class RegisteredUserResult:
    username: str
    email: str | None
    given_name: str | None
    family_name: str | None
    created_by: str | None
    enabled: bool
    roles: tuple[str, ...]


@dataclass(frozen=True)
class RegisteredUsersPageResult:
    page: int
    page_size: int
    total: int
    users: tuple[RegisteredUserResult, ...]


def validate_allowed_email_domain(email: str, allowed_domain: str) -> None:
    parts = email.split("@", maxsplit=1)
    if len(parts) != 2 or parts[1].lower() != allowed_domain.lower():
        raise ValidationException(f"Solo se permite registro con correos @{allowed_domain}.")


def unique_roles(roles: list[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    deduped: list[str] = []
    for role in roles:
        normalized = role.strip().lower()
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        deduped.append(normalized)
    return tuple(deduped)
