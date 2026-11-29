from __future__ import annotations

from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from persistence_kit.storage.errors import StorageConfigError

try:
    from botocore.signers import CloudFrontSigner
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding, rsa
except ImportError:  # pragma: no cover - handled at runtime.
    CloudFrontSigner = None

_ESCAPED_NEWLINE = "\\n"


def _pem_bytes(private_key: str) -> bytes:
    text = private_key.strip()
    if _ESCAPED_NEWLINE in text and "\n" not in text:
        text = text.replace(_ESCAPED_NEWLINE, "\n")
    return text.encode("utf-8")


def _load_rsa_key(private_key: str):
    try:
        key = serialization.load_pem_private_key(_pem_bytes(private_key), password=None)
    except (TypeError, ValueError) as exc:
        raise StorageConfigError(
            "MEDIA_CDN_PRIVATE_KEY no es una llave privada PEM sin contraseña."
        ) from exc
    if not isinstance(key, rsa.RSAPrivateKey):
        raise StorageConfigError("MEDIA_CDN_PRIVATE_KEY debe ser una llave RSA.")
    return key


class CloudFrontUrlSigner:
    """Firma URLs de CloudFront con canned policy, para servir un bucket privado por el CDN.

    CloudFront valida las firmas RSA con SHA-1; la llave pública va en el key group.
    """

    def __init__(
        self,
        *,
        base_url: str,
        key_pair_id: str,
        private_key: str,
        path_prefix: str = "",
    ) -> None:
        if CloudFrontSigner is None:
            raise StorageConfigError(
                "Faltan boto3 y cryptography para firmar URLs de CloudFront: "
                "instala persistence-kit[storage-cdn]."
            )
        if not (base_url and key_pair_id and private_key):
            raise StorageConfigError(
                "MEDIA_CDN_BASE_URL, MEDIA_CDN_KEY_PAIR_ID y MEDIA_CDN_PRIVATE_KEY van juntas."
            )
        self._key = _load_rsa_key(private_key)
        self._base_url = base_url.strip().rstrip("/")
        prefix = path_prefix.strip().strip("/")
        self._path_prefix = f"/{prefix}" if prefix else ""
        self._signer = CloudFrontSigner(key_pair_id.strip(), self._rsa_sign)

    def _rsa_sign(self, message: bytes) -> bytes:
        return self._key.sign(message, padding.PKCS1v15(), hashes.SHA1())

    def url_of(self, object_key: str) -> str:
        return f"{self._base_url}{self._path_prefix}/{quote(object_key, safe='/')}"

    def sign(self, object_key: str, *, expires_in: int) -> str:
        expires_at = datetime.now(timezone.utc) + timedelta(seconds=expires_in)
        return self._signer.generate_presigned_url(
            self.url_of(object_key), date_less_than=expires_at
        )
