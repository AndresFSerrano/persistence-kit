from typing import Any

from persistence_kit.security.ports import TokenVerifier
from persistence_kit.security.providers.repository_identity_provider import RepositoryIdentityProvider


class StatelessSessionVerifier:
    def __init__(self, *, verifier: TokenVerifier) -> None:
        self._verifier = verifier

    async def verify(self, token: str) -> dict[str, Any]:
        return self._verifier.verify(token)


class RepositorySessionVerifier:
    def __init__(self, *, provider: RepositoryIdentityProvider) -> None:
        self._provider = provider

    async def verify(self, token: str) -> dict[str, Any]:
        return await self._provider.verify_access_token(access_token=token)
