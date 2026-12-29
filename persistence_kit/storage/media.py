from __future__ import annotations

from pathlib import Path
from typing import Iterable

from persistence_kit.storage.content_types import (
    CONTENT_SIGNATURES,
    ContentCheck,
    Signature,
    SignaturePart,
    check_content,
    normalize_content_type,
    sanitize_content,
)
from persistence_kit.storage.contracts import (
    DEFAULT_CONTENT_TYPE,
    ObjectStorage,
    UploadedFile,
    ValidatedUpload,
)
from persistence_kit.storage.errors import ContentRejectedError
from persistence_kit.storage.metadata import remove_metadata

__all__ = [
    "CONTENT_SIGNATURES",
    "MediaStorage",
    "Signature",
    "SignaturePart",
    "normalize_content_type",
]


class MediaStorage:
    CONTENT_TYPE_TO_EXTENSION: dict[str, str] = {
        "image/jpeg": "jpg",
        "image/png": "png",
        "image/webp": "webp",
        "image/gif": "gif",
        "image/svg+xml": "svg",
        "application/pdf": "pdf",
        "video/mp4": "mp4",
        "text/vtt": "vtt",
    }
    DEFAULT_ALLOWED_CONTENT_TYPES: tuple[str, ...] = (
        "image/jpeg",
        "image/png",
        "image/webp",
    )
    DEFAULT_MAX_BYTES: int = 5 * 1024 * 1024

    def __init__(
        self,
        *,
        storage: ObjectStorage,
        public_base_url: str | None,
        url_prefix: str,
        allowed_content_types: Iterable[str] | None = None,
        max_bytes: int | None = None,
        verify_signature: bool = False,
        strip_metadata: bool = False,
    ) -> None:
        self._storage = storage
        self._public_base_url = (public_base_url or "").rstrip("/")
        self._url_prefix = "/" + url_prefix.strip("/")
        self._allowed_content_types = tuple(
            normalize_content_type(content_type)
            for content_type in (
                allowed_content_types
                if allowed_content_types is not None
                else self.DEFAULT_ALLOWED_CONTENT_TYPES
            )
        )
        self._max_bytes = max_bytes if max_bytes is not None else self.DEFAULT_MAX_BYTES
        self._verify_signature = verify_signature
        self._strip_metadata = strip_metadata

    @property
    def url_prefix(self) -> str:
        return self._url_prefix

    @property
    def object_storage(self) -> ObjectStorage:
        return self._storage

    @property
    def allowed_content_types(self) -> tuple[str, ...]:
        return self._allowed_content_types

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    @property
    def verify_signature(self) -> bool:
        return self._verify_signature

    @property
    def strip_metadata(self) -> bool:
        return self._strip_metadata

    def validate_upload(self, data: bytes, content_type: str | None) -> bytes:
        from persistence_kit.api.exceptions import ValidationException

        content_type = normalize_content_type(content_type)
        if not data:
            raise ValidationException("El archivo está vacío.")
        if content_type not in self._allowed_content_types:
            allowed = ", ".join(self._allowed_content_types)
            raise ValidationException(
                f"Tipo de archivo no permitido. Permitidos: {allowed}."
            )
        if len(data) > self._max_bytes:
            max_mb = self._max_bytes // (1024 * 1024)
            raise ValidationException(
                f"El archivo excede el tamaño máximo permitido de {max_mb}MB."
            )
        try:
            if self._verify_signature:
                data = self._checked_content(data, content_type)
            return remove_metadata(data, content_type) if self._strip_metadata else data
        except ContentRejectedError as exc:
            raise ValidationException(str(exc)) from exc

    def _checked_content(self, data: bytes, content_type: str) -> bytes:
        from persistence_kit.api.exceptions import ValidationException

        data = sanitize_content(data, content_type)
        result = check_content(data, content_type)
        if result is ContentCheck.UNVERIFIABLE:
            raise ValidationException(
                f"No es posible comprobar el contenido de un archivo de tipo {content_type}."
            )
        if result is ContentCheck.MISMATCH:
            raise ValidationException(
                f"El contenido del archivo no corresponde a su tipo ({content_type})."
            )
        return data

    async def read_validated_upload(self, upload: UploadedFile) -> ValidatedUpload:
        data = await upload.read(self._max_bytes + 1)
        content_type = normalize_content_type(upload.content_type)
        kept = self.validate_upload(data, content_type)
        return ValidatedUpload(data=kept, content_type=content_type)

    async def read_upload(self, upload: UploadedFile) -> bytes:
        validated = await self.read_validated_upload(upload)
        return validated.data

    async def upload(
        self,
        key: str,
        data: bytes,
        content_type: str = DEFAULT_CONTENT_TYPE,
    ) -> str:
        return await self._storage.upload(key, data, content_type=content_type)

    async def upload_file(
        self,
        key: str,
        file_path: Path,
        content_type: str = DEFAULT_CONTENT_TYPE,
    ) -> str:
        return await self._storage.upload_file(key, file_path, content_type=content_type)

    async def read(self, key: str) -> bytes:
        return await self._storage.read(key)

    async def content_type_of(self, key: str) -> str:
        return await self._storage.content_type_of(key)

    async def delete(self, key: str) -> None:
        await self._storage.delete(key)

    @staticmethod
    def copies_scope(key: str) -> str:
        return f"{key}.widths/"

    def copy_key(self, key: str, width: int) -> str:
        return f"{self.copies_scope(key)}{width}.webp"

    async def delete_with_copies(self, key: str) -> None:
        await self.delete(key)
        await self.remove_scope_dir(self.copies_scope(key))

    async def generate_presigned_url(self, key: str, expires_in: int = 3600) -> str:
        return await self._storage.generate_presigned_url(key, expires_in=expires_in)

    def build_url(self, key: str | None) -> str | None:
        if not key:
            return None
        return f"{self._public_base_url}{self._url_prefix}/{key}"

    async def remove_other_files_in_scope(self, scope: str, keep_key: str) -> None:
        existing_keys = await self._storage.list_keys(prefix=scope)
        for existing in existing_keys:
            if existing != keep_key:
                await self._storage.delete(existing)

    async def remove_scope_dir(self, scope: str) -> None:
        existing_keys = await self._storage.list_keys(prefix=scope)
        for existing in existing_keys:
            await self._storage.delete(existing)
