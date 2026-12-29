from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from inspect import isawaitable
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import FileResponse, RedirectResponse
from starlette import status
from starlette.responses import Response

from persistence_kit.api.exceptions import NotFoundException
from persistence_kit.settings import PersistenceKitSettings
from persistence_kit.storage.content_types import is_inline_content, is_sandboxed_content
from persistence_kit.storage.contracts import DEFAULT_CONTENT_TYPE
from persistence_kit.storage.errors import StorageConfigError, StorageNotFoundError
from persistence_kit.storage.factory import get_export_storage
from persistence_kit.storage.image_copies import DEFAULT_LIMITS, ReductionLimits, read_image_copy
from persistence_kit.storage.images import WEBP_CONTENT_TYPE
from persistence_kit.storage.local import LocalExportStorageProvider, LocalObjectStorage
from persistence_kit.storage.media import MediaStorage

SettingsProvider = Callable[[], PersistenceKitSettings]
WAITING_CACHE_CONTROL = "public, max-age=60"
NOSNIFF_HEADERS = {"X-Content-Type-Options": "nosniff"}
SANDBOX_POLICY = "default-src 'none'; img-src data:; style-src 'unsafe-inline'; sandbox"
SANDBOXED_HEADERS = {**NOSNIFF_HEADERS, "Content-Security-Policy": SANDBOX_POLICY}
CurrentUserDependency = Callable[..., Any]
ExportDownloadAuthorizer = Callable[[str, Any], None | Awaitable[None]]


def build_local_export_storage_router(
    *,
    settings_provider: SettingsProvider,
    optional_current_user_dependency: CurrentUserDependency | None = None,
    authorize_download: ExportDownloadAuthorizer | None = None,
    prefix: str = "/exports",
    tags: Sequence[str] | None = None,
    route_path: str = "/local/{key:path}",
    summary: str = "Descargar archivo de exportacion local",
) -> APIRouter:
    router = APIRouter(prefix=prefix, tags=list(tags or ("Export Storage",)))
    current_user_dependency = optional_current_user_dependency or _anonymous_current_user

    @router.get(
        route_path,
        status_code=status.HTTP_200_OK,
        summary=summary,
    )
    async def download_local_export_ep(
        key: str,
        token: str | None = None,
        current_user: Any | None = Depends(current_user_dependency),
    ):
        return await serve_local_export(
            settings_provider=settings_provider,
            key=key,
            token=token,
            current_user=current_user,
            authorize_download=authorize_download,
        )

    return router


async def serve_local_export(
    *,
    settings_provider: SettingsProvider,
    key: str,
    token: str | None = None,
    current_user: Any | None = None,
    authorize_download: ExportDownloadAuthorizer | None = None,
) -> FileResponse:
    storage = _get_local_export_storage(settings_provider)
    if token and storage.validate_download_token(key, token):
        pass
    else:
        if current_user is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="No tiene permisos para acceder a este recurso.",
            )
        if authorize_download is not None:
            authorization_result = authorize_download(key, current_user)
            if isawaitable(authorization_result):
                await authorization_result

    file_path = storage.get_file_path(key)
    if not file_path.is_file():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Archivo de exportacion no encontrado.",
        )

    media_type = await _export_media_type(storage, key, file_path)
    return FileResponse(
        path=file_path,
        filename=file_path.name,
        media_type=media_type,
        headers=_media_headers(media_type),
    )


async def _export_media_type(storage: LocalObjectStorage, key: str, file_path: Path) -> str:
    stored_type = await storage.content_type_of(key)
    if stored_type == DEFAULT_CONTENT_TYPE:
        return guess_export_media_type(file_path)
    return stored_type


def guess_export_media_type(file_path: Path) -> str:
    if file_path.suffix.lower() == ".xlsx":
        return "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    if file_path.suffix.lower() == ".csv":
        return "text/csv"
    return DEFAULT_CONTENT_TYPE


def _get_local_export_storage(
    settings_provider: SettingsProvider,
) -> LocalExportStorageProvider:
    try:
        storage = get_export_storage(settings_provider())
    except StorageConfigError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(exc),
        ) from exc
    if not isinstance(storage, LocalExportStorageProvider):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Storage local no disponible.",
        )
    return storage


def _anonymous_current_user() -> None:
    return None


async def serve_media_object(
    storage: MediaStorage,
    key: str,
    *,
    media_type: str | None = None,
    redirect: bool = True,
) -> Response:
    """Entrega un objeto del almacenamiento de medios.

    En disco manda el archivo. En S3 redirige a una URL firmada; con `redirect=False`
    lo lee y lo entrega desde la API, para un front que lo pide con `fetch` y no deja
    conectarse a otros orígenes (`connect-src 'self'`). Siempre manda
    `X-Content-Type-Options: nosniff`, y todo lo que no sea imagen, PDF, audio o video
    sale como adjunto. El SVG se muestra con una `Content-Security-Policy` que no deja
    correr código ni cargar nada de afuera.
    """
    backend = storage.object_storage
    if isinstance(backend, LocalObjectStorage):
        file_path = backend.get_file_path(key)
        if not file_path.is_file():
            raise NotFoundException(detail="Archivo no encontrado.")
        content_type = media_type or await backend.content_type_of(key)
        return _file_response(file_path, content_type)
    if redirect:
        presigned_url = await storage.generate_presigned_url(key)
        return RedirectResponse(url=presigned_url, headers=NOSNIFF_HEADERS)
    return await _proxied_response(storage, key, media_type)


async def serve_image_copy(
    storage: MediaStorage,
    key: str,
    width: int,
    *,
    cache_control: str,
    waiting_cache_control: str = WAITING_CACHE_CONTROL,
    limits: ReductionLimits = DEFAULT_LIMITS,
) -> Response:
    copy = await read_image_copy(storage, key, width, limits=limits)
    if copy.data is None:
        response = await serve_media_object(storage, key, redirect=False)
    else:
        response = Response(
            content=copy.data, media_type=WEBP_CONTENT_TYPE, headers=dict(NOSNIFF_HEADERS)
        )
    response.headers["Cache-Control"] = cache_control if copy.settled else waiting_cache_control
    return response


async def serve_local_media(
    storage: MediaStorage,
    key: str,
    token: str | None,
    *,
    media_type: str | None = None,
) -> Response:
    """Entrega un archivo en disco por la URL firmada que da `generate_presigned_url`.

    Sin un `token` vigente para esa clave responde 401; con S3 la URL es la de S3 o la del CDN.
    """
    backend = storage.object_storage
    if not isinstance(backend, LocalObjectStorage):
        raise NotFoundException(detail="Archivo no encontrado.")
    if not token or not backend.validate_download_token(key, token):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="No tiene permisos para acceder a este recurso.",
        )
    return await serve_media_object(storage, key, media_type=media_type)


async def _proxied_response(
    storage: MediaStorage,
    key: str,
    media_type: str | None,
) -> Response:
    try:
        data = await storage.read(key)
        content_type = media_type or await storage.object_storage.content_type_of(key)
    except StorageNotFoundError as exc:
        raise NotFoundException(detail="Archivo no encontrado.") from exc
    headers = _media_headers(content_type)
    if not _is_shown_inline(content_type):
        headers["Content-Disposition"] = _attachment(Path(key).name)
    return Response(content=data, media_type=content_type, headers=headers)


def _media_headers(content_type: str) -> dict[str, str]:
    if is_sandboxed_content(content_type):
        return dict(SANDBOXED_HEADERS)
    return dict(NOSNIFF_HEADERS)


def _is_shown_inline(content_type: str) -> bool:
    return is_inline_content(content_type) or is_sandboxed_content(content_type)


def _file_response(file_path: Path, content_type: str) -> FileResponse:
    headers = _media_headers(content_type)
    if _is_shown_inline(content_type):
        return FileResponse(path=file_path, media_type=content_type, headers=headers)
    return FileResponse(
        path=file_path,
        media_type=content_type,
        filename=file_path.name,
        headers=headers,
    )


def _attachment(file_name: str) -> str:
    quoted = quote(file_name)
    if quoted != file_name:
        return f"attachment; filename*=utf-8''{quoted}"
    return f'attachment; filename="{file_name}"'
