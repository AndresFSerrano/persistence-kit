from __future__ import annotations

import struct
from io import BytesIO
from typing import TYPE_CHECKING

from persistence_kit.storage.content_types import canonical_content_type
from persistence_kit.storage.errors import StorageConfigError

if TYPE_CHECKING:
    from PIL import Image

WEBP_CONTENT_TYPE = "image/webp"
IMAGE_FORMATS = {"image/jpeg": "JPEG", "image/png": "PNG", WEBP_CONTENT_TYPE: "WEBP"}
JPEG_FORMAT = "JPEG"
WEBP_FORMAT = "WEBP"
DEFAULT_QUALITY = 80
DEFAULT_MAX_PIXELS = 64_000_000
DEFAULT_MAX_DECODED_PIXELS = 16_000_000
DETAIL_MARGIN = 2
TRANSPARENT_COST = 2
ORIENTATION_TAG = 0x0112
UPRIGHT = 1
TURNS = {
    2: "FLIP_LEFT_RIGHT",
    3: "ROTATE_180",
    4: "FLIP_TOP_BOTTOM",
    5: "TRANSPOSE",
    6: "ROTATE_270",
    7: "TRANSVERSE",
    8: "ROTATE_90",
}
SIDEWAYS = frozenset({5, 6, 7, 8})
COLOR_MODES = frozenset({"RGB", "RGBA", "P", "PA"})
GRAY_MODES = frozenset({"1", "L", "LA"})


def is_reducible(content_type: str | None) -> bool:
    return canonical_content_type(content_type) in IMAGE_FORMATS


def reduce_image(
    data: bytes,
    content_type: str | None,
    width: int,
    *,
    quality: int = DEFAULT_QUALITY,
    max_pixels: int = DEFAULT_MAX_PIXELS,
    max_decoded_pixels: int = DEFAULT_MAX_DECODED_PIXELS,
) -> bytes | None:
    try:
        from PIL import Image
    except ImportError as exc:
        raise StorageConfigError(
            "Falta Pillow para reducir imágenes: instala persistence-kit[images]."
        ) from exc
    if width < 1:
        raise ValueError("El ancho debe ser mayor que cero.")
    image_format = IMAGE_FORMATS.get(canonical_content_type(content_type))
    if image_format is None:
        return None
    try:
        with Image.open(BytesIO(data), formats=(image_format,)) as image:
            return _reduced(image, image_format, width, quality, max_pixels, max_decoded_pixels)
    except (OSError, ValueError, SyntaxError, EOFError, struct.error, Image.DecompressionBombError):
        return None


def _reduced(
    image: Image.Image,
    image_format: str,
    width: int,
    quality: int,
    max_pixels: int,
    max_decoded_pixels: int,
) -> bytes | None:
    from PIL.Image import Resampling, Transpose

    if image.mode not in COLOR_MODES | GRAY_MODES or image.width * image.height > max_pixels:
        return None
    if image_format != JPEG_FORMAT and getattr(image, "n_frames", 1) > 1:
        return None
    cost = TRANSPARENT_COST if image.has_transparency_data else 1
    if image_format != JPEG_FORMAT and image.width * image.height * cost > max_decoded_pixels:
        return None
    orientation = image.getexif().get(ORIENTATION_TAG, UPRIGHT)
    size = _reduced_size(image.size, width, orientation in SIDEWAYS)
    if image_format == WEBP_FORMAT and size == image.size:
        return None
    if image_format == JPEG_FORMAT and not _fits_decoded(image, size, max_decoded_pixels):
        return None
    profile = image.info.get("icc_profile") if image.mode in COLOR_MODES else None
    mode = "RGBA" if image.has_transparency_data else "RGB"
    picture = image if image.mode == mode else image.convert(mode)
    if picture.size != size:
        picture = picture.resize(size, Resampling.LANCZOS)
    turn = TURNS.get(orientation)
    if turn is not None:
        picture = picture.transpose(Transpose[turn])
    out = BytesIO()
    picture.save(out, WEBP_FORMAT, quality=quality, icc_profile=profile)
    return out.getvalue()


def _reduced_size(size: tuple[int, int], width: int, sideways: bool) -> tuple[int, int]:
    shown_width = size[1] if sideways else size[0]
    if shown_width <= width:
        return size
    return max(1, round(size[0] * width / shown_width)), max(1, round(size[1] * width / shown_width))


def _fits_decoded(image: Image.Image, size: tuple[int, int], max_decoded_pixels: int) -> bool:
    if image.info.get("progressive") and image.width * image.height > max_decoded_pixels:
        return False
    image.draft(None, (size[0] * DETAIL_MARGIN, size[1] * DETAIL_MARGIN))
    return image.width * image.height <= max_decoded_pixels
