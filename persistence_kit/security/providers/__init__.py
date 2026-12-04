__all__ = [
    "CognitoIdentityProvider",
    "KmsKeyProvider",
    "LocalKeyProvider",
    "MemoryKeyProvider",
    "MemorySecurityProvider",
    "RepositoryIdentityProvider",
]

_PROVIDERS = {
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


def __getattr__(name: str):
    if name in _PROVIDERS:
        from importlib import import_module

        module_name, attr = _PROVIDERS[name]
        value = getattr(import_module(module_name), attr)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
