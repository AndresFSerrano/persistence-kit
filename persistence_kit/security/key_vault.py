"""A vault for stored credentials: seals with the key ring of ``SecretSealer`` and still opens the old JSON envelopes."""

import base64
import binascii
import json

from persistence_kit.security.sealing import UNOPENED, SealedSecretError, SecretSealer

ENVELOPE_VERSION = 1
ENVELOPE_NONCE_BYTES = 12
DEFAULT_CONTEXT = "key-vault"


def is_json_envelope(sealed: str) -> bool:
    return sealed.lstrip().startswith("{")


class SealedKeyVault:
    """Seals stored credentials with ``sealer`` and opens what was sealed before rotation.

    New values are sealed in the format of the sealer (``v2.<kid>.<base64>`` with
    a key ring). Values written by ``json.dumps(encrypt(plaintext, key))`` of
    ``persistence_kit.security.encrypted`` still open with ``legacy_key``, the
    32-byte AES key they were sealed with, without the age limit of a request
    envelope, and ``needs_reseal`` reports them so a rotation command moves them
    to the ring.
    """

    def __init__(self, sealer: SecretSealer, *, legacy_key: bytes | None = None, context: str = DEFAULT_CONTEXT) -> None:
        self._sealer = sealer
        self._legacy_key = legacy_key
        self._context = context

    def seal(self, plaintext: str) -> str:
        return self._sealer.seal(plaintext, context=self._context)

    def open(self, sealed: str) -> str:
        if is_json_envelope(sealed):
            return self._open_envelope(sealed)
        return self._sealer.open(sealed, context=self._context)

    def needs_reseal(self, sealed: str) -> bool:
        return is_json_envelope(sealed) or self._sealer.needs_reseal(sealed)

    def reseal(self, sealed: str) -> str:
        if not self.needs_reseal(sealed):
            return sealed
        return self.seal(self.open(sealed))

    def _open_envelope(self, sealed: str) -> str:
        from cryptography.exceptions import InvalidTag
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        if self._legacy_key is None:
            raise SealedSecretError(UNOPENED)
        try:
            envelope = json.loads(sealed)
            if envelope["v"] != ENVELOPE_VERSION:
                raise ValueError("unsupported envelope version")
            nonce = base64.b64decode(envelope["nonce"], validate=True)
            ciphertext = base64.b64decode(envelope["ciphertext"], validate=True)
            if len(nonce) != ENVELOPE_NONCE_BYTES:
                raise ValueError("wrong nonce size")
            sealed_at = str(int(envelope["ts"])).encode()
            return AESGCM(self._legacy_key).decrypt(nonce, ciphertext, sealed_at).decode("utf-8")
        except (InvalidTag, KeyError, TypeError, ValueError, binascii.Error) as error:
            raise SealedSecretError(UNOPENED) from error
