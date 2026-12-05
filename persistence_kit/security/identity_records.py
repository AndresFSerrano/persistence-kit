from dataclasses import dataclass, field
from uuid import UUID, uuid4

from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG, register_entity

IDENTITY_USER_KEY = "identity_user"
IDENTITY_REFRESH_TOKEN_KEY = "identity_refresh_token"
IDENTITY_RESET_CODE_KEY = "identity_reset_code"


@dataclass(slots=True)
class IdentityUser:
    username: str
    email: str
    password_hash: str
    created_at: float
    given_name: str | None = None
    family_name: str | None = None
    created_by: str | None = None
    enabled: bool = False
    roles: str = ""
    failed_attempts: int = 0
    locked_until: float = 0.0
    password_changed_at: float = 0.0
    last_login_at: float | None = None
    id: UUID = field(default_factory=uuid4)


@dataclass(slots=True)
class IdentityRefreshToken:
    jti: str
    username: str
    family_id: str
    issued_at: float
    expires_at: float
    revoked_at: float | None = None
    replaced_by: str | None = None
    id: UUID = field(default_factory=uuid4)


@dataclass(slots=True)
class IdentityResetCode:
    username: str
    code_hash: str
    expires_at: float
    attempts: int = 0
    id: UUID = field(default_factory=uuid4)


def register_identity_entities() -> None:
    register_entity(
        IDENTITY_USER_KEY,
        {
            "entity": IdentityUser,
            "collection": "identity_users",
            "unique": {"username": "username", "email": "email"},
        },
    )
    register_entity(
        IDENTITY_REFRESH_TOKEN_KEY,
        {
            "entity": IdentityRefreshToken,
            "collection": "identity_refresh_tokens",
            "unique": {"jti": "jti"},
            "indexes": {"by_username": ["username"], "by_family": ["family_id"]},
        },
    )
    register_entity(
        IDENTITY_RESET_CODE_KEY,
        {
            "entity": IdentityResetCode,
            "collection": "identity_reset_codes",
            "indexes": {"by_username": ["username"]},
        },
    )


def ensure_identity_entities_registered() -> None:
    keys = (IDENTITY_USER_KEY, IDENTITY_REFRESH_TOKEN_KEY, IDENTITY_RESET_CODE_KEY)
    if not all(key in ENTITY_CONFIG for key in keys):
        register_identity_entities()
