import base64
import binascii
import hashlib
import hmac
import secrets

MIN_SEALING_SECRET_LENGTH = 32
NONCE_BYTES = 12
VERSION = "v1"
SEALING_PURPOSE = b"persistence-kit/seal"
DERIVING_PURPOSE = b"persistence-kit/derive"


class SealedSecretError(RuntimeError):
    """Raised when a sealed secret cannot be opened with the configured key."""


class SecretSealer:
    def __init__(self, secret: str) -> None:
        if len(secret) < MIN_SEALING_SECRET_LENGTH:
            raise ValueError(f"The sealing secret needs at least {MIN_SEALING_SECRET_LENGTH} characters.")
        root = secret.encode("utf-8")
        self._sealing_key = hmac.new(root, SEALING_PURPOSE, hashlib.sha256).digest()
        self._deriving_key = hmac.new(root, DERIVING_PURPOSE, hashlib.sha256).digest()

    def seal(self, plaintext: str, *, context: str) -> str:
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        nonce = secrets.token_bytes(NONCE_BYTES)
        sealed = AESGCM(self._sealing_key).encrypt(nonce, plaintext.encode("utf-8"), context.encode("utf-8"))
        return f"{VERSION}.{base64.urlsafe_b64encode(nonce + sealed).decode('ascii')}"

    def open(self, sealed: str, *, context: str) -> str:
        from cryptography.exceptions import InvalidTag
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        version, _, body = sealed.partition(".")
        try:
            raw = base64.urlsafe_b64decode(body) if version == VERSION else b""
            opened = AESGCM(self._sealing_key).decrypt(raw[:NONCE_BYTES], raw[NONCE_BYTES:], context.encode("utf-8"))
        except (InvalidTag, ValueError, binascii.Error) as error:
            raise SealedSecretError("The sealed secret does not open with the configured key.") from error
        return opened.decode("utf-8")

    def derive(self, *parts: str, size: int) -> bytes:
        return self.digest(*parts)[:size]

    def digest(self, *parts: str) -> bytes:
        return hmac.new(self._deriving_key, "\n".join(parts).encode("utf-8"), hashlib.sha256).digest()
