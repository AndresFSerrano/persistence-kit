from __future__ import annotations

import re
import struct
import zlib
from collections.abc import Callable, Iterator

from persistence_kit.storage.content_types import canonical_content_type
from persistence_kit.storage.errors import ContentRejectedError

DAMAGED_FILE = "El archivo está dañado o incompleto."

UPRIGHT = 1
ORIENTATION_TAG = 0x0112
SHORT_TYPE = 3
EXIF_HEADER = b"Exif\x00\x00"
TIFF_BYTE_ORDERS = {b"II*\x00": "<", b"MM\x00*": ">"}

JPEG_START = b"\xff\xd8"
JPEG_END = 0xD9
JPEG_SCAN = 0xDA
JPEG_COMMENT = 0xFE
JPEG_APP0 = 0xE0
JPEG_APP1 = 0xE1
JPEG_APP2 = 0xE2
JPEG_APP14 = 0xEE
JPEG_APP_MARKERS = range(0xE0, 0xF0)
JPEG_BARE_MARKERS = frozenset({0x01, 0xD8, *range(0xD0, 0xD8)})
JPEG_KEPT_APPS = {JPEG_APP0: b"JFIF\x00", JPEG_APP2: b"ICC_PROFILE\x00", JPEG_APP14: b"Adobe"}
JPEG_NEXT_MARKER = re.compile(rb"\xff[^\x00\xff]")
JPEG_SCAN_END = re.compile(rb"\xff[^\x00\xd0-\xd7\xff]")

PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
PNG_HEADER = b"IHDR"
PNG_EXIF = b"eXIf"
PNG_END = b"IEND"
PNG_KEPT_CHUNKS = frozenset(
    {
        PNG_HEADER,
        b"PLTE",
        b"IDAT",
        PNG_END,
        b"tRNS",
        b"cHRM",
        b"gAMA",
        b"iCCP",
        b"sBIT",
        b"sRGB",
        b"cICP",
        b"mDCV",
        b"cLLI",
        b"bKGD",
        b"hIST",
        b"pHYs",
        b"sPLT",
        b"acTL",
        b"fcTL",
        b"fdAT",
    }
)

WEBP_HEADER_SIZE = 12
WEBP_EXTENDED = b"VP8X"
WEBP_EXIF = b"EXIF"
WEBP_KEPT_CHUNKS = frozenset({b"VP8 ", b"VP8L", WEBP_EXTENDED, b"ALPH", b"ANIM", b"ANMF", b"ICCP"})
WEBP_EXIF_FLAG = 0x08
WEBP_XMP_FLAG = 0x04

VIDEO_METADATA_BOXES = frozenset({b"udta", b"meta", b"uuid"})
VIDEO_PARENT_BOXES = frozenset({b"moov", b"trak"})
VIDEO_BLANK_BOX = b"free"


def read_orientation(tiff: bytes) -> int:
    order = TIFF_BYTE_ORDERS.get(tiff[:4])
    if order is None:
        return UPRIGHT
    try:
        (start,) = struct.unpack_from(f"{order}I", tiff, 4)
        (count,) = struct.unpack_from(f"{order}H", tiff, start)
        for index in range(count):
            tag, kind, _, value = struct.unpack_from(f"{order}HHIH", tiff, start + 2 + index * 12)
            if tag == ORIENTATION_TAG and kind == SHORT_TYPE:
                return value if 1 <= value <= 8 else UPRIGHT
    except struct.error:
        return UPRIGHT
    return UPRIGHT


def orientation_only(orientation: int) -> bytes:
    entry = struct.pack(">HHIHH", ORIENTATION_TAG, SHORT_TYPE, 1, orientation, 0)
    return b"MM\x00*" + struct.pack(">IH", 8, 1) + entry + struct.pack(">I", 0)


def _jpeg_segment(marker: int, payload: bytes) -> bytes:
    return struct.pack(">BBH", 0xFF, marker, len(payload) + 2) + payload


def _is_kept_segment(marker: int, payload: bytes) -> bool:
    if marker in JPEG_APP_MARKERS:
        header = JPEG_KEPT_APPS.get(marker)
        return header is not None and payload.startswith(header)
    return marker != JPEG_COMMENT


def clean_jpeg(data: bytes) -> bytes:
    kept: list[bytes] = []
    orientation = UPRIGHT
    position = len(JPEG_START)
    while found := JPEG_NEXT_MARKER.search(data, position):
        marker, position = data[found.end() - 1], found.end()
        if marker == JPEG_END:
            kept.append(found.group())
            break
        if marker in JPEG_BARE_MARKERS:
            continue
        length = int.from_bytes(data[position : position + 2], "big")
        payload = data[position + 2 : position + length]
        if length < 2 or len(payload) != length - 2:
            raise ContentRejectedError(DAMAGED_FILE)
        position += length
        if marker == JPEG_APP1 and payload.startswith(EXIF_HEADER):
            orientation = read_orientation(payload[len(EXIF_HEADER) :])
        if _is_kept_segment(marker, payload):
            kept.append(_jpeg_segment(marker, payload))
        if marker == JPEG_SCAN:
            ending = JPEG_SCAN_END.search(data, position)
            stop = ending.start() if ending else len(data)
            kept.append(data[position:stop])
            position = stop
    if orientation != UPRIGHT:
        kept.insert(0, _jpeg_segment(JPEG_APP1, EXIF_HEADER + orientation_only(orientation)))
    return JPEG_START + b"".join(kept)


def _png_chunk(kind: bytes, payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + kind + payload + struct.pack(">I", zlib.crc32(kind + payload))


def clean_png(data: bytes) -> bytes:
    kept: list[bytes] = []
    orientation = UPRIGHT
    position = len(PNG_SIGNATURE)
    kind = b""
    while kind != PNG_END:
        length = int.from_bytes(data[position : position + 4], "big")
        kind = data[position + 4 : position + 8]
        chunk = data[position : position + length + 12]
        if len(chunk) != length + 12:
            raise ContentRejectedError(DAMAGED_FILE)
        position += len(chunk)
        if kind == PNG_EXIF:
            orientation = read_orientation(chunk[8:-4])
        if kind in PNG_KEPT_CHUNKS:
            kept.append(chunk)
    if orientation != UPRIGHT:
        kept.insert(1, _png_chunk(PNG_EXIF, orientation_only(orientation)))
    return PNG_SIGNATURE + b"".join(kept)


def _webp_chunk(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("<I", len(payload)) + payload + bytes(len(payload) % 2)


def _webp_chunks(data: bytes) -> Iterator[tuple[bytes, bytes]]:
    position = WEBP_HEADER_SIZE
    end = min(len(data), int.from_bytes(data[4:8], "little") + 8)
    while position + 8 <= end:
        kind = data[position : position + 4]
        length = int.from_bytes(data[position + 4 : position + 8], "little")
        payload = data[position + 8 : position + 8 + length]
        if len(payload) != length:
            raise ContentRejectedError(DAMAGED_FILE)
        yield kind, payload
        position += 8 + length + length % 2


def clean_webp(data: bytes) -> bytes:
    chunks = list(_webp_chunks(data))
    orientation = UPRIGHT
    for kind, payload in chunks:
        if kind == WEBP_EXIF:
            orientation = read_orientation(payload.removeprefix(EXIF_HEADER))
    turned = orientation != UPRIGHT and any(kind == WEBP_EXTENDED for kind, _ in chunks)
    kept: list[bytes] = []
    for kind, payload in chunks:
        if kind == WEBP_EXTENDED and payload:
            flags = payload[0] & ~(WEBP_EXIF_FLAG | WEBP_XMP_FLAG)
            payload = bytes([flags | WEBP_EXIF_FLAG if turned else flags]) + payload[1:]
        if kind in WEBP_KEPT_CHUNKS:
            kept.append(_webp_chunk(kind, payload))
    if turned:
        kept.append(_webp_chunk(WEBP_EXIF, orientation_only(orientation)))
    body = b"".join(kept)
    return b"RIFF" + struct.pack("<I", len(body) + 4) + b"WEBP" + body


def _video_boxes(data: bytes, start: int, end: int) -> Iterator[tuple[bytes, int, int, int]]:
    position = start
    while position + 8 <= end:
        size = int.from_bytes(data[position : position + 4], "big")
        header = 8
        if size == 1:
            size = int.from_bytes(data[position + 8 : position + 16], "big")
            header = 16
        if size == 0:
            size = end - position
        if size < header:
            raise ContentRejectedError(DAMAGED_FILE)
        stop = min(position + size, end)
        yield data[position + 4 : position + 8], position, min(position + header, stop), stop
        position = stop


def _video_metadata(data: bytes) -> list[tuple[int, int, int]]:
    found: list[tuple[int, int, int]] = []
    pending = [(0, len(data))]
    while pending:
        start, end = pending.pop()
        for kind, position, content, stop in _video_boxes(data, start, end):
            if kind in VIDEO_METADATA_BOXES:
                found.append((position, content, stop))
            elif kind in VIDEO_PARENT_BOXES:
                pending.append((content, stop))
    return sorted(found)


def clean_video(data: bytes) -> bytes:
    source = memoryview(data)
    kept: list[bytes | memoryview] = []
    copied = 0
    for position, content, stop in _video_metadata(data):
        kept += [source[copied : position + 4], VIDEO_BLANK_BOX, source[position + 8 : content], bytes(stop - content)]
        copied = stop
    return b"".join([*kept, source[copied:]])


METADATA_CLEANERS: dict[str, Callable[[bytes], bytes]] = {
    "image/jpeg": clean_jpeg,
    "image/png": clean_png,
    "image/webp": clean_webp,
    "video/mp4": clean_video,
    "video/quicktime": clean_video,
}


def remove_metadata(data: bytes, content_type: str | None) -> bytes:
    clean = METADATA_CLEANERS.get(canonical_content_type(content_type))
    return clean(data) if clean else data
