from persistence_kit.authenticated_user import AuthenticatedUser
from persistence_kit.security.factory import (
    MEMORY_JWT_ISSUER,
    MEMORY_JWT_SECRET,
    MEMORY_JWT_TTL_SECONDS,
    get_identity_provider,
    get_second_factor_provider,
    get_session_verifier,
    get_token_verifier,
    get_key_provider,
)
from persistence_kit.security.ports import (
    IdentityProvider,
    KeyProvider,
    SecondFactorProvider,
    SessionVerifier,
    TokenVerifier,
    public_key_der_b64,
)
from persistence_kit.security.registration import (
    LoginChallenge,
    LoginResult,
    LoginStart,
    LogoutResult,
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
    SecondFactorStep,
    UserStatusUpdateResult,
    unique_roles,
    validate_allowed_email_domain,
)

_LAZY = {
    "CognitoIdentityProvider": (
        "persistence_kit.security.providers.cognito_identity_provider",
        "CognitoIdentityProvider",
    ),
    "MemorySecurityProvider": (
        "persistence_kit.security.providers.memory_security_provider",
        "MemorySecurityProvider",
    ),
    "RepositoryIdentityProvider": (
        "persistence_kit.security.providers.repository_identity_provider",
        "RepositoryIdentityProvider",
    ),
    "SecondFactorIdentityProvider": (
        "persistence_kit.security.providers.second_factor_identity_provider",
        "SecondFactorIdentityProvider",
    ),
    "IdentitySecondFactor": ("persistence_kit.security.identity_records", "IdentitySecondFactor"),
    "IdentityTrustedDevice": ("persistence_kit.security.identity_records", "IdentityTrustedDevice"),
    "register_second_factor_entities": (
        "persistence_kit.security.identity_records",
        "register_second_factor_entities",
    ),
    "SecretSealer": ("persistence_kit.security.sealing", "SecretSealer"),
    "SealedSecretError": ("persistence_kit.security.sealing", "SealedSecretError"),
    "IdentityUser": ("persistence_kit.security.identity_records", "IdentityUser"),
    "IdentityRefreshToken": ("persistence_kit.security.identity_records", "IdentityRefreshToken"),
    "IdentityResetCode": ("persistence_kit.security.identity_records", "IdentityResetCode"),
    "register_identity_entities": ("persistence_kit.security.identity_records", "register_identity_entities"),
    "ScryptCost": ("persistence_kit.security.passwords", "ScryptCost"),
    "hash_password": ("persistence_kit.security.passwords", "hash_password"),
    "verify_password": ("persistence_kit.security.passwords", "verify_password"),
    "CognitoJwtVerifier": (
        "persistence_kit.security.token_verifiers.cognito_jwt_verifier",
        "CognitoJwtVerifier",
    ),
    "MemoryJwtVerifier": (
        "persistence_kit.security.token_verifiers.memory_jwt_verifier",
        "MemoryJwtVerifier",
    ),
    "RepositorySessionVerifier": (
        "persistence_kit.security.token_verifiers.session_verifiers",
        "RepositorySessionVerifier",
    ),
    "StatelessSessionVerifier": (
        "persistence_kit.security.token_verifiers.session_verifiers",
        "StatelessSessionVerifier",
    ),
    "LocalKeyProvider": (
        "persistence_kit.security.providers.encryption_provider",
        "LocalKeyProvider",
    ),
    "MemoryKeyProvider": (
        "persistence_kit.security.providers.encryption_provider",
        "MemoryKeyProvider",
    ),
    "KmsKeyProvider": (
        "persistence_kit.security.providers.encryption_provider",
        "KmsKeyProvider",
    ),
}

__all__ = [
    "AuthenticatedUser",
    "IdentityProvider",
    "KeyProvider",
    "SessionVerifier",
    "TokenVerifier",
    "CognitoIdentityProvider",
    "MemorySecurityProvider",
    "RepositoryIdentityProvider",
    "SecondFactorIdentityProvider",
    "SecondFactorProvider",
    "IdentitySecondFactor",
    "IdentityTrustedDevice",
    "register_second_factor_entities",
    "SecretSealer",
    "SealedSecretError",
    "IdentityUser",
    "IdentityRefreshToken",
    "IdentityResetCode",
    "register_identity_entities",
    "ScryptCost",
    "hash_password",
    "verify_password",
    "CognitoJwtVerifier",
    "MemoryJwtVerifier",
    "RepositorySessionVerifier",
    "StatelessSessionVerifier",
    "LocalKeyProvider",
    "KmsKeyProvider",
    "MemoryKeyProvider",
    "MEMORY_JWT_SECRET",
    "MEMORY_JWT_ISSUER",
    "MEMORY_JWT_TTL_SECONDS",
    "get_identity_provider",
    "get_second_factor_provider",
    "get_session_verifier",
    "get_token_verifier",
    "get_key_provider",
    "public_key_der_b64",
    "RegistrationResult",
    "RoleAssignmentResult",
    "UserStatusUpdateResult",
    "LoginResult",
    "LoginStart",
    "LoginChallenge",
    "SecondFactorStep",
    "SecondFactorEnrollment",
    "SecondFactorLogin",
    "SecondFactorStatus",
    "RefreshTokensResult",
    "LogoutResult",
    "PasswordChangeResult",
    "PasswordResetCodeRequestResult",
    "PasswordResetConfirmResult",
    "PasswordResetResult",
    "RegisteredUserResult",
    "RegisteredUsersPageResult",
    "validate_allowed_email_domain",
    "unique_roles",
]


def __getattr__(name: str):
    if name in _LAZY:
        from importlib import import_module

        module_name, attr = _LAZY[name]
        value = getattr(import_module(module_name), attr)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
