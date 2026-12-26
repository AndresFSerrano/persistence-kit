from enum import Enum
from typing import Annotated

from pydantic import Field, field_validator, model_validator
from pydantic_settings import NoDecode, SettingsConfigDict

from persistence_kit.settings.cache_settings import CacheBackend, CacheSettings
from persistence_kit.settings.queue_settings import EventsBackend, QueueBackend, QueueWorkerPlace
from persistence_kit.settings.repo_settings import RepoSettings
from persistence_kit.settings.parsers import parse_str_map, split_csv_list


class AuthProvider(str, Enum):
    MEMORY = "memory"
    COGNITO = "cognito"
    REPOSITORY = "repository"


class ExportStorageProvider(str, Enum):
    LOCAL = "local"
    S3 = "s3"


class MediaStorageProvider(str, Enum):
    LOCAL = "local"
    S3 = "s3"


class DeploymentStage(str, Enum):
    LOCAL = "local"
    DEV = "dev"
    PRODUCTION = "production"

class EncryptedType(str, Enum):
    MEMORY = "memory"
    LOCAL = "local"
    KMS = "kms"


LOCAL_DEFAULT_JOB_SERVICE_API_KEY = "local-job-service-dev-key-32-bytes"
DEFAULT_MEMORY_JWT_SECRET = "memory-local-secret-not-for-production-12345"
DEFAULT_MEMORY_JWT_ISSUER = "memory-sandbox"
DEFAULT_MEMORY_JWT_TTL_SECONDS = 3600
MIN_SECOND_FACTOR_SECRET_LENGTH = 32
MIN_RESET_CODE_DIGITS = 6


class PersistenceKitSettings(RepoSettings):
    stage: DeploymentStage = DeploymentStage.LOCAL

    # Auth
    auth_enabled: bool = False
    auth_provider: AuthProvider = AuthProvider.MEMORY
    memory_jwt_secret: str = DEFAULT_MEMORY_JWT_SECRET
    memory_jwt_issuer: str = DEFAULT_MEMORY_JWT_ISSUER
    memory_jwt_ttl_seconds: int = DEFAULT_MEMORY_JWT_TTL_SECONDS
    memory_seed_user_password: str = "Temporal123!"
    memory_seed_role_codes: tuple[str, ...] = ()
    memory_seed_user_domain: str = "example.com"
    memory_seed_created_by: str | None = None
    auth_rate_limit_enabled: bool | None = None
    auth_rate_limit_window_seconds: int = 300
    auth_login_rate_limit: int = 10
    auth_refresh_rate_limit: int = 30
    auth_password_rate_limit: int = 5
    auth_lockout_pair_attempts: int = 5
    auth_lockout_user_attempts: int = 20
    auth_lockout_client_attempts: int = 20
    auth_lockout_seconds: int = 900
    trusted_proxy_hops: int = Field(default=1, ge=0)
    identity_jwt_secret: str | None = None
    identity_jwt_issuer: str = "persistence-kit"
    identity_access_ttl_seconds: int = Field(default=900, gt=0)
    identity_refresh_ttl_seconds: int = Field(default=1_209_600, gt=0)
    identity_lockout_attempts: int = Field(default=5, ge=0)
    identity_lockout_seconds: int = Field(default=900, ge=0)
    identity_reset_code_ttl_seconds: int = Field(default=900, gt=0)
    identity_reset_code_digits: int = Field(default=0, ge=0, le=10)
    identity_password_min_length: int = Field(default=10, ge=1)
    identity_mail_reset_enabled: bool = False
    identity_session_cache_seconds: float = Field(default=5.0, ge=0)
    identity_sessions_per_kind: int = Field(default=0, ge=0)
    identity_session_max_seconds: int = Field(default=0, ge=0)
    identity_second_factor_enabled: bool = False
    identity_second_factor_secret: str | None = None
    identity_second_factor_issuer: str = Field(default="persistence-kit", min_length=1)
    identity_second_factor_challenge_seconds: int = Field(default=600, gt=0)
    identity_trusted_device_seconds: int = Field(default=2_592_000, ge=0)
    identity_trusted_device_excluded_roles: Annotated[tuple[str, ...], NoDecode] = ()

    # Export Storage
    export_storage_provider: ExportStorageProvider = ExportStorageProvider.LOCAL
    local_export_storage_dir: str = ".local"
    local_export_url_secret: str = "local-export-dev-secret-key-32-bytes"

    # Media Storage (user-uploaded assets like product images, avatars, etc.)
    media_storage_provider: MediaStorageProvider = MediaStorageProvider.LOCAL
    local_media_storage_dir: str = ".local/media"
    local_media_url_path: str = "/media"
    aws_s3_media_bucket: str | None = None
    media_cdn_base_url: str | None = None
    media_cdn_path_prefix: str = ""
    media_cdn_key_pair_id: str | None = None
    media_cdn_private_key: str | None = None

    # Cognito
    cognito_user_pool_id: str | None = None
    cognito_app_client_id: str | None = None
    cognito_app_client_secret: str | None = None
    cognito_allowed_email_domain: str = "udea.edu.co"
    cognito_list_users_cache_ttl_seconds: float = 5.0
    cognito_list_users_cache_swr_seconds: float = 25.0
    cognito_list_users_concurrency: int = 20

    # Service
    service_name: str = "api"
    service_version: str = "0.1.0"

    # Observability
    observability_enabled: bool = True
    log_level: str = "INFO"
    log_format: str = "json"
    log_actor_key: str = ""
    environment: str = ""
    traces_sample_ratio: float = Field(default=1.0, ge=0.0, le=1.0)
    metrics_enabled: bool = True
    metrics_endpoint: str = "/metrics"
    otlp_traces_endpoint: str = "http://tempo:4318/v1/traces"

    # Job Service
    public_base_url: str | None = None
    healthcheck_path: str = "/api/v1/health"
    job_service_enabled: bool = False
    job_service_url: str | None = None
    job_service_api_key: str = LOCAL_DEFAULT_JOB_SERVICE_API_KEY
    inngest_dashboard_url: str | None = None

    # AWS
    aws_region: str = "us-east-1"
    aws_s3_export_bucket: str | None = None

    # REST client (outbound)
    rest_default_timeout_seconds: float = 10.0
    rest_default_max_retries: int = 2
    rest_default_verify_tls: bool = True
    rest_default_user_agent: str | None = None
    rest_service_urls: dict[str, str] = {}

    # Work queue and events
    queue_backend: QueueBackend = QueueBackend.REPOSITORY
    queue_worker: QueueWorkerPlace = QueueWorkerPlace.INSIDE
    queue_min_slots: int = Field(default=4, ge=1)
    queue_max_slots: int = Field(default=20, ge=1)
    queue_group_share: float = Field(default=0.8, gt=0, le=1)
    queue_slow_seconds: float = Field(default=25.0, gt=0)
    queue_round_seconds: float = Field(default=2.0, gt=0)
    queue_held_seconds: float = Field(default=60.0, gt=0)
    queue_stop_seconds: float = Field(default=8.0, ge=0)
    queue_attempts: int = Field(default=5, ge=1)
    queue_failed_days: float = Field(default=7.0, gt=0)
    queue_state_seconds: float = Field(default=60.0, gt=0)
    queue_group_field: str = "group_id"
    queue_sealing_secret: str | None = None
    queue_sealing_keys: str = ""
    events_backend: EventsBackend | None = None
    events_channel: str = "service_events"

    encrypted_type: EncryptedType = EncryptedType.MEMORY
    encrypted_private_key: str = ""
    kms_key_id: str = ""

    model_config = SettingsConfigDict(extra="ignore")

    @property
    def is_local_stage(self) -> bool:
        return self.stage == DeploymentStage.LOCAL

    @property
    def docs_enabled(self) -> bool:
        return self.is_local_stage

    @property
    def seed_quick_access_enabled(self) -> bool:
        return (
            self.is_local_stage
            and self.auth_enabled
            and self.auth_provider == AuthProvider.MEMORY
        )

    @model_validator(mode="after")
    def resolve_rate_limit_default(self) -> "PersistenceKitSettings":
        if self.auth_rate_limit_enabled is None:
            self.auth_rate_limit_enabled = not self.is_local_stage
        return self

    @model_validator(mode="after")
    def require_second_factor_secret(self) -> "PersistenceKitSettings":
        if not self.identity_second_factor_enabled:
            return self
        if self.auth_provider is not AuthProvider.REPOSITORY:
            raise ValueError("IDENTITY_SECOND_FACTOR_ENABLED needs AUTH_PROVIDER=repository.")
        if len(self.identity_second_factor_secret or "") < MIN_SECOND_FACTOR_SECRET_LENGTH:
            raise ValueError(
                "IDENTITY_SECOND_FACTOR_SECRET needs at least "
                f"{MIN_SECOND_FACTOR_SECRET_LENGTH} characters when the second factor is enabled."
            )
        return self

    @model_validator(mode="after")
    def require_shared_rate_limit_in_production(self) -> "PersistenceKitSettings":
        if self.stage != DeploymentStage.PRODUCTION:
            return self
        if CacheSettings().cache_backend is CacheBackend.MEMORY:
            raise ValueError(
                "CACHE_BACKEND=memory is not allowed when STAGE is production: the auth "
                "rate limit and the encrypted replay guard need a cache every replica "
                "shares. Use dynamodb or mongo."
            )
        if not self.auth_rate_limit_enabled:
            raise ValueError(
                "AUTH_RATE_LIMIT_ENABLED cannot be false when STAGE is production."
            )
        return self

    @field_validator("identity_reset_code_digits")
    def refuse_short_reset_codes(cls, value: int) -> int:
        if 0 < value < MIN_RESET_CODE_DIGITS:
            raise ValueError(f"IDENTITY_RESET_CODE_DIGITS goes from {MIN_RESET_CODE_DIGITS} to 10, or 0 for the long code.")
        return value

    @field_validator("memory_seed_role_codes", "identity_trusted_device_excluded_roles", mode="before")
    def split_role_codes(cls, value):
        if value is None:
            return ()
        if isinstance(value, str):
            return tuple(split_csv_list(value) or ())
        return value

    @field_validator("rest_service_urls", mode="before")
    def parse_rest_service_urls(cls, value):
        return parse_str_map(value)
