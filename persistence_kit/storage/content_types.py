from __future__ import annotations

from collections.abc import Callable
from enum import Enum

import filetype

from persistence_kit.storage.errors import ContentRejectedError
from persistence_kit.storage.svg import SVG_CONTENT_TYPE, sanitize_svg
from persistence_kit.utils.text import decode_text

SignaturePart = tuple[int, bytes]
Signature = tuple[SignaturePart, ...]
ContentSanitizer = Callable[[bytes], bytes]

GENERIC_BINARY = "application/octet-stream"
OLE2_HEADER: Signature = ((0, b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"),)

CONTENT_SIGNATURES: dict[str, tuple[Signature, ...]] = {
    "application/pdf": (((0, b"%PDF-"),),),
    "image/png": (((0, b"\x89PNG\r\n\x1a\n"),),),
    "image/jpeg": (((0, b"\xff\xd8\xff"),),),
    "image/gif": (((0, b"GIF87a"),), ((0, b"GIF89a"),)),
    "image/webp": (((0, b"RIFF"), (8, b"WEBP")),),
    "video/mp4": (((4, b"ftyp"),),),
    "text/vtt": (((0, b"WEBVTT"),), ((0, b"\xef\xbb\xbfWEBVTT"),)),
    "application/msword": (OLE2_HEADER,),
    "application/vnd.ms-excel": (OLE2_HEADER,),
    "application/vnd.ms-powerpoint": (OLE2_HEADER,),
    "application/vnd.ms-outlook": (OLE2_HEADER,),
    "application/x-ole-storage": (OLE2_HEADER,),
}

CONTENT_SANITIZERS: dict[str, ContentSanitizer] = {
    SVG_CONTENT_TYPE: sanitize_svg,
}

SANDBOXED_CONTENT_TYPES: frozenset[str] = frozenset({SVG_CONTENT_TYPE})

CONTENT_ALIASES: dict[str, str] = {
    "image/jpg": "image/jpeg",
    "image/pjpeg": "image/jpeg",
    "image/apng": "image/png",
    "image/x-png": "image/png",
    "image/x-ms-bmp": "image/bmp",
    "image/x-bmp": "image/bmp",
    "image/vnd.microsoft.icon": "image/x-icon",
    "image/heif": "image/heic",
    "audio/x-wav": "audio/wav",
    "audio/wave": "audio/wav",
    "audio/vnd.wave": "audio/wav",
    "audio/mp3": "audio/mpeg",
    "audio/x-mp3": "audio/mpeg",
    "audio/x-mpeg": "audio/mpeg",
    "audio/mpeg3": "audio/mpeg",
    "audio/x-m4a": "audio/mp4",
    "audio/m4a": "audio/mp4",
    "audio/x-aac": "audio/aac",
    "audio/x-flac": "audio/flac",
    "audio/x-aiff": "audio/aiff",
    "audio/x-midi": "audio/midi",
    "audio/mid": "audio/midi",
    "video/avi": "video/x-msvideo",
    "application/x-pdf": "application/pdf",
    "application/x-zip-compressed": "application/zip",
    "application/x-zip": "application/zip",
    "application/x-gzip": "application/gzip",
    "application/vnd.rar": "application/x-rar-compressed",
}

CONTENT_FAMILIES: tuple[frozenset[str], ...] = (
    frozenset(
        {
            "video/mp4",
            "audio/mp4",
            "video/quicktime",
            "video/x-m4v",
            "video/3gpp",
            "video/3gpp2",
            "audio/3gpp",
            "audio/3gpp2",
        }
    ),
    frozenset({"audio/ogg", "audio/opus", "video/ogg", "application/ogg"}),
    frozenset({"video/webm", "audio/webm", "video/x-matroska", "audio/x-matroska"}),
    frozenset(
        {
            "application/zip",
            "application/epub+zip",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            "application/vnd.oasis.opendocument.text",
            "application/vnd.oasis.opendocument.spreadsheet",
            "application/vnd.oasis.opendocument.presentation",
        }
    ),
)

TEXT_CONTENT_TYPES: frozenset[str] = frozenset(
    {
        "application/json",
        "application/x-ndjson",
        "application/xml",
        "application/javascript",
        "application/ecmascript",
        "application/yaml",
        "application/x-yaml",
        "application/csv",
        "application/sql",
        "application/graphql",
    }
)
TEXT_SUFFIXES = ("+json", "+xml")
SPREADSHEET_TEXT_TYPES: frozenset[str] = frozenset({"text/csv", "application/csv"})


class ContentCheck(str, Enum):
    MATCHES = "matches"
    MISMATCH = "mismatch"
    UNVERIFIABLE = "unverifiable"


def normalize_content_type(content_type: str | None) -> str:
    return (content_type or "").split(";", 1)[0].strip().lower()


def canonical_content_type(content_type: str | None) -> str:
    normalized = normalize_content_type(content_type)
    return CONTENT_ALIASES.get(normalized, normalized)


def is_text_type(content_type: str) -> bool:
    return (
        content_type.startswith("text/")
        or content_type in TEXT_CONTENT_TYPES
        or content_type.endswith(TEXT_SUFFIXES)
    )


INLINE_CONTENT_TYPES = frozenset({"application/pdf"})
INLINE_CONTENT_FAMILIES = ("image/", "audio/", "video/")


def is_active_content(content_type: str | None) -> bool:
    normalized = normalize_content_type(content_type)
    return normalized == "text/html" or normalized.endswith(("/xml", "+xml"))


def is_inline_content(content_type: str | None) -> bool:
    normalized = canonical_content_type(content_type)
    if is_active_content(normalized):
        return False
    return normalized in INLINE_CONTENT_TYPES or normalized.startswith(INLINE_CONTENT_FAMILIES)


def is_sandboxed_content(content_type: str | None) -> bool:
    return canonical_content_type(content_type) in SANDBOXED_CONTENT_TYPES


def sanitize_content(data: bytes, content_type: str | None) -> bytes:
    sanitizer = CONTENT_SANITIZERS.get(canonical_content_type(content_type))
    if sanitizer is None:
        return data
    return sanitizer(data)


def is_plain_text(data: bytes) -> bool:
    if b"\x00" in data:
        return False
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def _is_text_of(data: bytes, content_type: str) -> bool:
    if content_type in SPREADSHEET_TEXT_TYPES:
        return decode_text(data) is not None
    return is_plain_text(data)


def detect_content_type(data: bytes) -> str | None:
    detected = filetype.guess_mime(data)
    return canonical_content_type(detected) if detected else None


def family_of(content_type: str) -> frozenset[str]:
    for family in CONTENT_FAMILIES:
        if content_type in family:
            return family
    return frozenset({content_type})


def _detector_types() -> frozenset[str]:
    return frozenset(canonical_content_type(kind.mime) for kind in filetype.types) - {GENERIC_BINARY}


DETECTOR_TYPES = _detector_types()


def is_detectable(content_type: str) -> bool:
    return any(member in DETECTOR_TYPES for member in family_of(content_type))


def _matches_signature(data: bytes, signature: Signature) -> bool:
    return all(data.startswith(magic, offset) for offset, magic in signature)


def _signature_check(data: bytes, content_type: str) -> ContentCheck | None:
    signatures = CONTENT_SIGNATURES.get(content_type) or CONTENT_SIGNATURES.get(
        canonical_content_type(content_type)
    )
    if signatures is None:
        return None
    if any(_matches_signature(data, signature) for signature in signatures):
        return ContentCheck.MATCHES
    return ContentCheck.MISMATCH


def _sanitizer_check(data: bytes, content_type: str) -> ContentCheck | None:
    if canonical_content_type(content_type) not in CONTENT_SANITIZERS:
        return None
    try:
        sanitize_content(data, content_type)
    except ContentRejectedError:
        return ContentCheck.MISMATCH
    return ContentCheck.MATCHES


def _detector_check(data: bytes, content_type: str) -> ContentCheck | None:
    declared = canonical_content_type(content_type)
    if not is_detectable(declared):
        return None
    detected = detect_content_type(data)
    if detected is not None and detected in family_of(declared):
        return ContentCheck.MATCHES
    return ContentCheck.MISMATCH


CONTENT_CHECKS = (_signature_check, _sanitizer_check, _detector_check)


def check_content(data: bytes, content_type: str | None) -> ContentCheck:
    normalized = normalize_content_type(content_type)
    text = is_text_type(normalized)
    if text and not _is_text_of(data, normalized):
        return ContentCheck.MISMATCH
    for check in CONTENT_CHECKS:
        result = check(data, normalized)
        if result is not None:
            return result
    return ContentCheck.MATCHES if text else ContentCheck.UNVERIFIABLE
