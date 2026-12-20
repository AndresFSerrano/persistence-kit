"""AES-GCM sealing of short secrets, with a key ring for rotation.

``SecretSealer(secret)`` seals in the ``v1.<base64>`` format with a key derived
from ``secret``. ``SecretSealer(secret, keys="k2:<secret>,k1:<secret>")`` seals in
``v2.<kid>.<base64>`` with the first key of the ring and opens any ``v2`` value
whose key id is still in the ring, plus every ``v1`` value with ``secret``.

``digest`` and ``derive`` always come from ``secret``, never from the ring, so
blind indexes built with them do not change when the ring rotates. ``secret``
is therefore permanent: rotate the ring, not ``secret``.
"""

import base64
import binascii
import hashlib
import hmac
import re
import secrets

MIN_SEALING_SECRET_LENGTH = 32
NONCE_BYTES = 12
VERSION = "v1"
RING_VERSION = "v2"
SEALING_PURPOSE = b"persistence-kit/seal"
DERIVING_PURPOSE = b"persistence-kit/derive"
KEY_ID = re.compile(r"[A-Za-z0-9_-]{1,32}")
UNOPENED = "The sealed secret does not open with the configured key."


class SealedSecretError(RuntimeError):
    """Raised when a sealed secret cannot be opened with the configured key."""


def _sealing_key(secret: str) -> bytes:
    if len(secret) < MIN_SEALING_SECRET_LENGTH:
        raise ValueError(f"The sealing secret needs at least {MIN_SEALING_SECRET_LENGTH} characters.")
    return hmac.new(secret.encode("utf-8"), SEALING_PURPOSE, hashlib.sha256).digest()


def parse_key_ring(keys: str) -> dict[str, bytes]:
    """``"kid:secret,kid:secret"`` to an ordered map of key id to sealing key; the first is the current one.

    Key ids are 1 to 32 of ``[A-Za-z0-9_-]``; secrets have at least 32
    characters and no commas.
    """
    ring: dict[str, bytes] = {}
    for entry in (part.strip() for part in keys.split(",")):
        if not entry:
            continue
        kid, separator, secret = entry.partition(":")
        if not separator or not KEY_ID.fullmatch(kid):
            raise ValueError("Each sealing key is written kid:secret, with a kid of letters, digits, '-' or '_'.")
        if kid in ring:
            raise ValueError(f"The sealing key id {kid!r} is repeated.")
        ring[kid] = _sealing_key(secret)
    return ring


class SecretSealer:
    def __init__(self, secret: str, *, keys: str = "") -> None:
        self._legacy_key = _sealing_key(secret)
        self._deriving_key = hmac.new(secret.encode("utf-8"), DERIVING_PURPOSE, hashlib.sha256).digest()
        self._ring = parse_key_ring(keys)
        self._current = next(iter(self._ring), None)

    @property
    def current_key_id(self) -> str | None:
        """The key id new values are sealed with, or ``None`` when they are sealed in ``v1``."""
        return self._current

    def seal(self, plaintext: str, *, context: str) -> str:
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        key = self._ring[self._current] if self._current else self._legacy_key
        nonce = secrets.token_bytes(NONCE_BYTES)
        sealed = AESGCM(key).encrypt(nonce, plaintext.encode("utf-8"), context.encode("utf-8"))
        body = base64.urlsafe_b64encode(nonce + sealed).decode("ascii")
        if self._current:
            return f"{RING_VERSION}.{self._current}.{body}"
        return f"{VERSION}.{body}"

    def _key_and_body(self, sealed: str) -> tuple[bytes | None, str]:
        version, _, rest = sealed.partition(".")
        if version == VERSION:
            return self._legacy_key, rest
        if version == RING_VERSION:
            kid, _, body = rest.partition(".")
            return self._ring.get(kid), body
        return None, ""

    def open(self, sealed: str, *, context: str) -> str:
        from cryptography.exceptions import InvalidTag
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        key, body = self._key_and_body(sealed)
        if key is None:
            raise SealedSecretError(UNOPENED)
        try:
            raw = base64.urlsafe_b64decode(body)
            opened = AESGCM(key).decrypt(raw[:NONCE_BYTES], raw[NONCE_BYTES:], context.encode("utf-8"))
        except (InvalidTag, ValueError, binascii.Error) as error:
            raise SealedSecretError(UNOPENED) from error
        return opened.decode("utf-8")

    def needs_reseal(self, sealed: str) -> bool:
        """Whether ``sealed`` was sealed with something other than the current key."""
        if self._current is None:
            return not sealed.startswith(f"{VERSION}.")
        return not sealed.startswith(f"{RING_VERSION}.{self._current}.")

    def reseal(self, sealed: str, *, context: str) -> str:
        """``sealed`` sealed again with the current key; returned as is when it already is."""
        if not self.needs_reseal(sealed):
            return sealed
        return self.seal(self.open(sealed, context=context), context=context)

    def derive(self, *parts: str, size: int) -> bytes:
        return self.digest(*parts)[:size]

    def digest(self, *parts: str) -> bytes:
        return hmac.new(self._deriving_key, "\n".join(parts).encode("utf-8"), hashlib.sha256).digest()
