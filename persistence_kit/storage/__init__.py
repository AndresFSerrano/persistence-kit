from persistence_kit.storage.contracts import BytesUpload, ObjectStorage, UrlSigner, ValidatedUpload
from persistence_kit.storage.errors import (
    ContentRejectedError,
    StorageConfigError,
    StorageError,
    StorageNotFoundError,
    StoragePathError,
    StoragePresignError,
    StorageUploadError,
)
from persistence_kit.storage.factory import (
    EXPORT_STORAGE_BUILDERS,
    ExportStorage,
    ExportStorageBuilder,
    build_media_storage,
    get_export_storage,
)

_LOCAL_EXPORTS = {"LocalObjectStorage", "LocalExportStorageProvider"}
_ROUTE_EXPORTS = {
    "SettingsProvider",
    "CurrentUserDependency",
    "ExportDownloadAuthorizer",
    "build_local_export_storage_router",
    "serve_local_export",
    "serve_media_object",
    "serve_image_copy",
    "serve_local_media",
    "guess_export_media_type",
}
_S3_EXPORTS = {"S3ObjectStorage", "S3ExportStorageProvider"}
_IMAGE_EXPORTS = {"reduce_image"}
_COPY_EXPORTS = {"ImageCopy", "ReductionLimits", "read_image_copy"}
_MEDIA_EXPORTS = {"MediaStorage"}
_CDN_EXPORTS = {"CloudFrontUrlSigner"}

__all__ = [
    "BytesUpload",
    "ObjectStorage",
    "UrlSigner",
    "ValidatedUpload",
    "StorageError",
    "StorageConfigError",
    "StorageNotFoundError",
    "StoragePathError",
    "StorageUploadError",
    "StoragePresignError",
    "ContentRejectedError",
    "LocalObjectStorage",
    "LocalExportStorageProvider",
    "S3ObjectStorage",
    "S3ExportStorageProvider",
    "CloudFrontUrlSigner",
    "ExportStorage",
    "ExportStorageBuilder",
    "EXPORT_STORAGE_BUILDERS",
    "get_export_storage",
    "MediaStorage",
    "build_media_storage",
    "ImageCopy",
    "ReductionLimits",
    "read_image_copy",
    "reduce_image",
    "SettingsProvider",
    "CurrentUserDependency",
    "ExportDownloadAuthorizer",
    "build_local_export_storage_router",
    "serve_local_export",
    "serve_media_object",
    "serve_image_copy",
    "serve_local_media",
    "guess_export_media_type",
]


def __getattr__(name: str):
    if name in _LOCAL_EXPORTS:
        from persistence_kit.storage import local

        value = getattr(local, name)
        globals()[name] = value
        return value
    if name in _ROUTE_EXPORTS:
        from persistence_kit.storage import routes

        value = getattr(routes, name)
        globals()[name] = value
        return value
    if name in _S3_EXPORTS:
        from persistence_kit.storage import s3

        value = getattr(s3, name)
        globals()[name] = value
        return value
    if name in _IMAGE_EXPORTS:
        from persistence_kit.storage import images

        value = getattr(images, name)
        globals()[name] = value
        return value
    if name in _COPY_EXPORTS:
        from persistence_kit.storage import image_copies

        value = getattr(image_copies, name)
        globals()[name] = value
        return value
    if name in _MEDIA_EXPORTS:
        from persistence_kit.storage import media

        value = getattr(media, name)
        globals()[name] = value
        return value
    if name in _CDN_EXPORTS:
        from persistence_kit.storage import cloudfront

        value = getattr(cloudfront, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
