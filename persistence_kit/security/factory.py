from collections.abc import Awaitable, Callable, Iterable
from functools import lru_cache
from typing import TYPE_CHECKING

from fastapi import HTTPException, status

from persistence_kit.security.ports import IdentityProvider, SecondFactorProvider, SessionVerifier, TokenVerifier
from persistence_kit.settings import (
    DEFAULT_MEMORY_JWT_ISSUER,
    DEFAULT_MEMORY_JWT_SECRET,
    DEFAULT_MEMORY_JWT_TTL_SECONDS,
    AuthProvider,
    PersistenceKitSettings,
    EncryptedType,
)
from persistence_kit.security.ports import KeyProvider

if TYPE_CHECKING:
    from persistence_kit.mail.message import MailMessage

MEMORY_JWT_SECRET = DEFAULT_MEMORY_JWT_SECRET
MEMORY_JWT_ISSUER = DEFAULT_MEMORY_JWT_ISSUER
MEMORY_JWT_TTL_SECONDS = DEFAULT_MEMORY_JWT_TTL_SECONDS
SECOND_FACTOR_CACHE_NAME = "second-factor"


def _normalized_seed_roles(seed_role_codes: Iterable[str]) -> tuple[str, ...]:
    return tuple(
        dict.fromkeys(role.strip().lower() for role in seed_role_codes if role.strip())
    )


@lru_cache
def _memory_security_provider(
    secret: str,
    issuer: str,
    ttl_seconds: int,
    seed_user_password: str,
    seed_role_codes: tuple[str, ...] = (),
    seed_user_domain: str = "example.com",
    seed_created_by: str | None = None,
) -> IdentityProvider:
    from persistence_kit.security.providers.memory_security_provider import MemorySecurityProvider

    return MemorySecurityProvider(
        jwt_secret=secret,
        jwt_issuer=issuer,
        token_ttl_seconds=ttl_seconds,
        seed_role_users=True,
        seed_user_password=seed_user_password,
        seed_role_codes=seed_role_codes,
        seed_user_domain=seed_user_domain,
        seed_created_by=seed_created_by,
    )


@lru_cache
def _memory_token_verifier(
    secret: str,
    issuer: str,
) -> TokenVerifier:
    from persistence_kit.security.token_verifiers.memory_jwt_verifier import MemoryJwtVerifier

    return MemoryJwtVerifier(secret=secret, issuer=issuer)


@lru_cache
def _identity_provider_cached(
    provider: str,
    cognito_region: str,
    cognito_user_pool_client_id: str | None,
    cognito_user_pool_client_secret: str | None,
    cognito_user_pool_id: str | None,
    cognito_list_users_cache_ttl_seconds: float,
    cognito_list_users_cache_swr_seconds: float,
    cognito_list_users_concurrency: int,
    memory_jwt_secret: str,
    memory_jwt_issuer: str,
    memory_jwt_ttl_seconds: int,
    memory_seed_user_password: str,
    memory_seed_role_codes: tuple[str, ...] = (),
    memory_seed_user_domain: str = "example.com",
    memory_seed_created_by: str | None = None,
) -> IdentityProvider:
    if provider == AuthProvider.MEMORY.value:
        return _memory_security_provider(
            memory_jwt_secret,
            memory_jwt_issuer,
            memory_jwt_ttl_seconds,
            memory_seed_user_password,
            memory_seed_role_codes,
            memory_seed_user_domain,
            memory_seed_created_by,
        )
    if provider == AuthProvider.COGNITO.value:
        from persistence_kit.cache.factory import get_cache
        from persistence_kit.security.providers.cognito_identity_provider import CognitoIdentityProvider

        return CognitoIdentityProvider(
            region=cognito_region,
            user_pool_client_id=cognito_user_pool_client_id,
            user_pool_client_secret=cognito_user_pool_client_secret,
            user_pool_id=cognito_user_pool_id,
            auto_verify_email=True,
            cache=get_cache("cognito_identity"),
            list_users_cache_ttl_seconds=cognito_list_users_cache_ttl_seconds,
            list_users_cache_swr_seconds=cognito_list_users_cache_swr_seconds,
            list_users_concurrency=cognito_list_users_concurrency,
        )
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail=f"Proveedor de identidad no soportado: '{provider}'.",
    )


def _identity_parts(mail_reset_enabled: bool, limits_sessions: bool) -> dict[str, object]:
    from persistence_kit.repository_factory import get_repo
    from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG
    from persistence_kit.security.identity_records import (
        IDENTITY_REFRESH_TOKEN_KEY,
        IDENTITY_RESET_CODE_KEY,
        IDENTITY_SESSION_KEY,
        IDENTITY_USER_KEY,
        ensure_identity_entities_registered,
        ensure_session_entities_registered,
    )

    ensure_identity_entities_registered()
    mail_sender = None
    if mail_reset_enabled:
        from persistence_kit.mail.factory import get_mail_sender

        mail_sender = get_mail_sender()
    users = get_repo(IDENTITY_USER_KEY)
    if limits_sessions:
        ensure_session_entities_registered()
    return {
        "users": users,
        "sessions": get_repo(IDENTITY_SESSION_KEY) if IDENTITY_SESSION_KEY in ENTITY_CONFIG else None,
        "refresh_tokens": get_repo(IDENTITY_REFRESH_TOKEN_KEY),
        "reset_codes": get_repo(IDENTITY_RESET_CODE_KEY),
        "mail_sender": mail_sender,
    }


@lru_cache
def _repository_identity_provider(
    secret: str,
    issuer: str,
    access_ttl_seconds: int,
    refresh_ttl_seconds: int,
    lockout_attempts: int,
    lockout_seconds: int,
    reset_code_ttl_seconds: int,
    password_min_length: int,
    mail_reset_enabled: bool,
    session_cache_seconds: float = 5.0,
    reset_code_digits: int = 0,
    sessions_per_kind: int = 0,
    session_max_seconds: int = 0,
    challenge_seconds: int = 600,
) -> IdentityProvider:
    from persistence_kit.cache.factory import get_cache
    from persistence_kit.security.providers.repository_identity_provider import RepositoryIdentityProvider

    needs_cache = reset_code_digits > 0 or sessions_per_kind > 0
    return RepositoryIdentityProvider(
        **_identity_parts(mail_reset_enabled, sessions_per_kind > 0 or session_max_seconds > 0),
        cache=get_cache(SECOND_FACTOR_CACHE_NAME) if needs_cache else None,
        challenge_seconds=challenge_seconds,
        reset_code_digits=reset_code_digits,
        sessions_per_kind=sessions_per_kind,
        session_max_seconds=session_max_seconds,
        jwt_secret=secret,
        jwt_issuer=issuer,
        access_ttl_seconds=access_ttl_seconds,
        refresh_ttl_seconds=refresh_ttl_seconds,
        lockout_attempts=lockout_attempts,
        lockout_seconds=lockout_seconds,
        reset_code_ttl_seconds=reset_code_ttl_seconds,
        password_min_length=password_min_length,
        session_cache_seconds=session_cache_seconds,
    )


@lru_cache
def _second_factor_identity_provider(
    secret: str,
    issuer: str,
    access_ttl_seconds: int,
    refresh_ttl_seconds: int,
    lockout_attempts: int,
    lockout_seconds: int,
    reset_code_ttl_seconds: int,
    password_min_length: int,
    mail_reset_enabled: bool,
    session_cache_seconds: float,
    sealing_secret: str,
    second_factor_issuer: str,
    challenge_seconds: int,
    trusted_device_seconds: int,
    trusted_device_excluded_roles: tuple[str, ...],
    reset_code_digits: int = 0,
    sessions_per_kind: int = 0,
    session_max_seconds: int = 0,
) -> SecondFactorProvider:
    from persistence_kit.cache.factory import get_cache
    from persistence_kit.repository_factory import get_repo
    from persistence_kit.security.identity_records import (
        IDENTITY_SECOND_FACTOR_KEY,
        IDENTITY_TRUSTED_DEVICE_KEY,
        ensure_second_factor_entities_registered,
    )
    from persistence_kit.security.providers.second_factor_identity_provider import SecondFactorIdentityProvider

    ensure_second_factor_entities_registered()
    return SecondFactorIdentityProvider(
        **_identity_parts(mail_reset_enabled, sessions_per_kind > 0 or session_max_seconds > 0),
        reset_code_digits=reset_code_digits,
        sessions_per_kind=sessions_per_kind,
        session_max_seconds=session_max_seconds,
        second_factors=get_repo(IDENTITY_SECOND_FACTOR_KEY),
        trusted_devices=get_repo(IDENTITY_TRUSTED_DEVICE_KEY),
        cache=get_cache(SECOND_FACTOR_CACHE_NAME),
        jwt_secret=secret,
        jwt_issuer=issuer,
        access_ttl_seconds=access_ttl_seconds,
        refresh_ttl_seconds=refresh_ttl_seconds,
        lockout_attempts=lockout_attempts,
        lockout_seconds=lockout_seconds,
        reset_code_ttl_seconds=reset_code_ttl_seconds,
        password_min_length=password_min_length,
        session_cache_seconds=session_cache_seconds,
        sealing_secret=sealing_secret,
        second_factor_issuer=second_factor_issuer,
        challenge_seconds=challenge_seconds,
        trusted_device_seconds=trusted_device_seconds,
        trusted_device_excluded_roles=trusted_device_excluded_roles,
    )


def _identity_secret(settings: PersistenceKitSettings) -> str:
    secret = settings.identity_jwt_secret or ""
    if len(secret) < 32:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Falta configuracion IDENTITY_JWT_SECRET de al menos 32 caracteres.",
        )
    return secret


def _repository_identity_options(settings: PersistenceKitSettings) -> tuple:
    return (
        _identity_secret(settings),
        settings.identity_jwt_issuer,
        settings.identity_access_ttl_seconds,
        settings.identity_refresh_ttl_seconds,
        settings.identity_lockout_attempts,
        settings.identity_lockout_seconds,
        settings.identity_reset_code_ttl_seconds,
        settings.identity_password_min_length,
        settings.identity_mail_reset_enabled,
        settings.identity_session_cache_seconds,
    )


def _session_options(settings: PersistenceKitSettings) -> tuple[int, int, int]:
    return (
        settings.identity_reset_code_digits,
        settings.identity_sessions_per_kind,
        settings.identity_session_max_seconds,
    )


def get_second_factor_provider(settings: PersistenceKitSettings) -> SecondFactorProvider:
    if settings.auth_provider != AuthProvider.REPOSITORY or not settings.identity_second_factor_enabled:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Falta configuracion IDENTITY_SECOND_FACTOR_ENABLED con AUTH_PROVIDER=repository.",
        )
    return _second_factor_identity_provider(
        *_repository_identity_options(settings),
        settings.identity_second_factor_secret or "",
        settings.identity_second_factor_issuer,
        settings.identity_second_factor_challenge_seconds,
        settings.identity_trusted_device_seconds,
        settings.identity_trusted_device_excluded_roles,
        *_session_options(settings),
    )


def get_identity_provider(
    settings: PersistenceKitSettings,
    *,
    reset_mail: "Callable[[str, str, int], MailMessage] | None" = None,
    session_limit: Callable[[str, str], Awaitable[int]] | None = None,
) -> IdentityProvider:
    """`reset_mail` takes the email, the code and the minutes it lasts and returns the message to send.

    `session_limit` takes the username and the kind of device and returns how many sessions of that kind the
    user may have open. It is asked only with `IDENTITY_SESSIONS_PER_KIND` above 0, which is the limit without it.
    Only the `repository` provider uses them; without `reset_mail` the kit writes a plain text of its own.
    """
    if settings.auth_provider == AuthProvider.REPOSITORY:
        if settings.identity_second_factor_enabled:
            provider = get_second_factor_provider(settings)
        else:
            provider = _repository_identity_provider(
                *_repository_identity_options(settings),
                *_session_options(settings),
                settings.identity_second_factor_challenge_seconds,
            )
        if reset_mail is not None:
            provider.use_reset_mail(reset_mail)
        if session_limit is not None:
            provider.use_session_limit(session_limit)
        return provider
    return _identity_provider_cached(
        settings.auth_provider.value,
        settings.aws_region,
        settings.cognito_app_client_id,
        settings.cognito_app_client_secret,
        settings.cognito_user_pool_id,
        settings.cognito_list_users_cache_ttl_seconds,
        settings.cognito_list_users_cache_swr_seconds,
        settings.cognito_list_users_concurrency,
        settings.memory_jwt_secret,
        settings.memory_jwt_issuer,
        settings.memory_jwt_ttl_seconds,
        settings.memory_seed_user_password,
        _normalized_seed_roles(settings.memory_seed_role_codes),
        settings.memory_seed_user_domain,
        settings.memory_seed_created_by,
    )


@lru_cache
def _token_verifier_cached(
    provider: str,
    cognito_region: str,
    cognito_user_pool_id: str,
    cognito_client_id: str | None,
    memory_jwt_secret: str,
    memory_jwt_issuer: str,
) -> TokenVerifier:
    if provider == AuthProvider.MEMORY.value:
        return _memory_token_verifier(memory_jwt_secret, memory_jwt_issuer)
    if provider == AuthProvider.COGNITO.value:
        if not cognito_user_pool_id:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Falta configuracion COGNITO_USER_POOL_ID.",
            )
        from persistence_kit.security.token_verifiers.cognito_jwt_verifier import CognitoJwtVerifier

        return CognitoJwtVerifier(
            region=cognito_region,
            user_pool_id=cognito_user_pool_id,
            client_id=cognito_client_id,
        )
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail=f"Proveedor de autenticacion no soportado: '{provider}'.",
    )


@lru_cache
def _repository_token_verifier(secret: str, issuer: str) -> TokenVerifier:
    from persistence_kit.security.token_verifiers.memory_jwt_verifier import MemoryJwtVerifier

    return MemoryJwtVerifier(secret=secret, issuer=issuer, accepted_token_use=("access",))


def get_token_verifier(settings: PersistenceKitSettings) -> TokenVerifier:
    if settings.auth_provider == AuthProvider.REPOSITORY:
        return _repository_token_verifier(_identity_secret(settings), settings.identity_jwt_issuer)
    return _token_verifier_cached(
        settings.auth_provider.value,
        settings.aws_region,
        settings.cognito_user_pool_id or "",
        settings.cognito_app_client_id,
        settings.memory_jwt_secret,
        settings.memory_jwt_issuer,
    )


def get_session_verifier(settings: PersistenceKitSettings) -> SessionVerifier:
    from persistence_kit.security.token_verifiers.session_verifiers import (
        RepositorySessionVerifier,
        StatelessSessionVerifier,
    )

    if settings.auth_provider == AuthProvider.REPOSITORY:
        return RepositorySessionVerifier(provider=get_identity_provider(settings))
    return StatelessSessionVerifier(verifier=get_token_verifier(settings))


@lru_cache
def _key_provider_cached(
    provider: str, kms_key_id: str, encrypted_private_key: str
) -> KeyProvider:
    from persistence_kit.security.providers.encryption_provider import (
        KmsKeyProvider,
        LocalKeyProvider,
        MemoryKeyProvider,
    )

    if provider == EncryptedType.MEMORY.value:
        return MemoryKeyProvider()
    if provider == EncryptedType.LOCAL.value:
        if not encrypted_private_key:
            raise RuntimeError("Falta configuracion ENCRYPTED_PRIVATE_KEY.")
        return LocalKeyProvider(encrypted_private_key)
    if provider == EncryptedType.KMS.value:
        if not kms_key_id:
            raise RuntimeError("Falta configuracion KMS_KEY_ID.")
        return KmsKeyProvider(kms_key_id)
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail=f"Proveedor de llaves no soportado: '{provider}'.",
    )


def get_key_provider(settings: PersistenceKitSettings) -> KeyProvider:
    return _key_provider_cached(
        settings.encrypted_type.value,
        settings.kms_key_id,
        settings.encrypted_private_key,
    )
