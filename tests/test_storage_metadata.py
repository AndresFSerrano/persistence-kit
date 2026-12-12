from __future__ import annotations

import struct
import zlib
from pathlib import Path

import pytest

from persistence_kit.api.exceptions import ValidationException
from persistence_kit.settings import PersistenceKitSettings
from persistence_kit.storage import BytesUpload, ContentRejectedError, build_media_storage
from persistence_kit.storage.local import LocalObjectStorage
from persistence_kit.storage.media import MediaStorage
from persistence_kit.storage.metadata import (
    DAMAGED_FILE,
    orientation_only,
    read_orientation,
    remove_metadata,
)

PLACE = b"+04.5981-074.0758/"
DEVICE = b"Telefono de prueba"
EXIF = b"Exif\x00\x00"
DRAWING = bytes(range(1, 60)) + b"\xff\x00" + b"\xff\xd3" + bytes(20)


def tiff(order: str, orientation: int | None) -> bytes:
    mark = b"II*\x00" if order == "<" else b"MM\x00*"
    entries = [struct.pack(f"{order}HHII", 0x010F, 2, len(DEVICE), 60)]
    if orientation is not None:
        entries.append(struct.pack(f"{order}HHIHH", 0x0112, 3, 1, orientation, 0))
    return mark + struct.pack(f"{order}IH", 8, len(entries)) + b"".join(entries) + DEVICE + PLACE


def segment(marker: int, payload: bytes) -> bytes:
    return struct.pack(">BBH", 0xFF, marker, len(payload) + 2) + payload


JFIF = segment(0xE0, b"JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00")
PROFILE = segment(0xE2, b"ICC_PROFILE\x00\x01\x01colores")
ADOBE = segment(0xEE, b"Adobe\x00d\x00\x00\x00\x00\x01")
TABLES = segment(0xDB, bytes(65)) + segment(0xC0, bytes(9))
SCAN = segment(0xDA, bytes(6)) + DRAWING
SECOND_SCAN = segment(0xC4, bytes(12)) + segment(0xDA, bytes(6)) + DRAWING


def jpeg(*head: bytes, trailer: bytes = b"") -> bytes:
    return b"\xff\xd8" + b"".join(head) + TABLES + SCAN + SECOND_SCAN + b"\xff\xd9" + trailer


def chunk(kind: bytes, payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + kind + payload + struct.pack(">I", zlib.crc32(kind + payload))


HEADER = chunk(b"IHDR", struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0))
PIXELS = chunk(b"IDAT", zlib.compress(b"\x00\xc8\x16\x7a"))
END = chunk(b"IEND", b"")


def png(*middle: bytes, trailer: bytes = b"") -> bytes:
    return b"\x89PNG\r\n\x1a\n" + HEADER + b"".join(middle) + PIXELS + END + trailer


def riff_chunk(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("<I", len(payload)) + payload + bytes(len(payload) % 2)


def webp(*chunks: bytes, trailer: bytes = b"") -> bytes:
    body = b"".join(chunks)
    return b"RIFF" + struct.pack("<I", len(body) + 4) + b"WEBP" + body + trailer


def extended(flags: int) -> bytes:
    return riff_chunk(b"VP8X", bytes([flags]) + bytes(9))


PICTURE = riff_chunk(b"VP8 ", b"dibujo.")


def box(kind: bytes, payload: bytes) -> bytes:
    return struct.pack(">I", len(payload) + 8) + kind + payload


def long_box(kind: bytes, payload: bytes) -> bytes:
    return struct.pack(">I4sQ", 1, kind, len(payload) + 16) + payload


TYPE = box(b"ftyp", b"isom\x00\x00\x02\x00isom")
TRACK_HEADER = box(b"tkhd", bytes(20))
FRAMES = box(b"mdat", bytes(range(40)))


def video(*boxes: bytes) -> bytes:
    return TYPE + box(b"moov", box(b"mvhd", bytes(30)) + b"".join(boxes)) + FRAMES


def carries_nothing(data: bytes) -> bool:
    return PLACE not in data and DEVICE not in data


@pytest.mark.parametrize("order", ["<", ">"])
@pytest.mark.parametrize("orientation", [3, 6, 8])
def test_a_turned_jpeg_keeps_only_its_orientation(order: str, orientation: int):
    source = jpeg(JFIF, segment(0xE1, EXIF + tiff(order, orientation)), PROFILE)

    cleaned = remove_metadata(source, "image/jpeg")

    assert carries_nothing(cleaned)
    assert cleaned == jpeg(segment(0xE1, EXIF + orientation_only(orientation)), JFIF, PROFILE)
    assert read_orientation(orientation_only(orientation)) == orientation


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param(segment(0xE1, EXIF + tiff(">", 1)), id="exif-upright"),
        pytest.param(segment(0xE1, EXIF + tiff(">", None)), id="exif-without-orientation"),
        pytest.param(segment(0xE1, b"http://ns.adobe.com/xap/1.0/\x00" + PLACE), id="xmp"),
        pytest.param(segment(0xE2, b"MPF\x00" + DEVICE), id="second-pictures"),
        pytest.param(segment(0xED, b"Photoshop 3.0\x00" + PLACE), id="iptc"),
        pytest.param(segment(0xFE, DEVICE), id="comment"),
        pytest.param(b"basura" + segment(0xEF, DEVICE), id="loose-bytes"),
        pytest.param(b"\xff\xff\xff" + segment(0xFE, DEVICE), id="fill-bytes"),
        pytest.param(b"\xff\x01", id="bare-marker"),
    ],
)
def test_a_jpeg_loses_what_is_not_the_picture(extra: bytes):
    assert remove_metadata(jpeg(JFIF, extra, ADOBE, PROFILE), "image/jpeg") == jpeg(JFIF, ADOBE, PROFILE)


def test_what_comes_after_a_jpeg_is_dropped():
    motion = jpeg(segment(0xE1, EXIF + tiff("<", 6))) + video(box(b"udta", PLACE))

    assert remove_metadata(jpeg(JFIF, trailer=motion), "image/jpeg") == jpeg(JFIF)


def test_a_jpeg_cut_in_the_middle_of_its_picture_keeps_what_it_has():
    cut = jpeg(JFIF)[:-2]

    assert remove_metadata(cut, "image/jpeg") == cut


@pytest.mark.parametrize(
    "extra",
    [
        chunk(b"eXIf", tiff(">", 1)),
        chunk(b"tEXt", b"Comment\x00" + DEVICE),
        chunk(b"iTXt", b"XML:com.adobe.xmp\x00\x00\x00\x00\x00" + PLACE),
        chunk(b"zTXt", b"Raw\x00\x00" + DEVICE),
        chunk(b"tIME", bytes(7)),
        chunk(b"caBX", PLACE),
    ],
)
def test_a_png_loses_what_is_not_the_picture(extra: bytes):
    gamma = chunk(b"gAMA", bytes(4))

    assert remove_metadata(png(extra, gamma, trailer=PLACE), "image/png") == png(gamma)


def test_a_turned_png_keeps_only_its_orientation():
    cleaned = remove_metadata(png(chunk(b"eXIf", tiff("<", 6))), "image/png")

    assert cleaned == png(chunk(b"eXIf", orientation_only(6)))


@pytest.mark.parametrize("exif_header", [b"", EXIF])
def test_a_turned_webp_keeps_only_its_orientation(exif_header: bytes):
    source = webp(
        extended(0x3C),
        riff_chunk(b"ICCP", b"colores"),
        PICTURE,
        riff_chunk(b"EXIF", exif_header + tiff("<", 8)),
        riff_chunk(b"XMP ", PLACE),
        trailer=DEVICE,
    )

    cleaned = remove_metadata(source, "image/webp")

    assert cleaned == webp(
        extended(0x38), riff_chunk(b"ICCP", b"colores"), PICTURE, riff_chunk(b"EXIF", orientation_only(8))
    )


def test_an_upright_webp_forgets_it_had_exif():
    source = webp(extended(0x1C), PICTURE, riff_chunk(b"EXIF", tiff("<", 1)), riff_chunk(b"XMP ", PLACE))

    assert remove_metadata(source, "image/webp") == webp(extended(0x10), PICTURE)


def test_a_simple_webp_stays_the_same():
    assert remove_metadata(webp(PICTURE), "image/webp") == webp(PICTURE)


@pytest.mark.parametrize("content_type", ["video/mp4", "video/quicktime"])
@pytest.mark.parametrize("make", [box, long_box])
def test_a_video_loses_its_place_and_keeps_every_byte_in_its_position(content_type: str, make):
    track = box(b"trak", TRACK_HEADER + make(b"meta", DEVICE))
    source = video(track, make(b"udta", box(b"\xa9xyz", PLACE)), make(b"meta", PLACE)) + make(b"uuid", PLACE)

    cleaned = remove_metadata(source, content_type)

    assert carries_nothing(cleaned)
    assert len(cleaned) == len(source)
    assert cleaned.index(FRAMES) == source.index(FRAMES)
    assert TRACK_HEADER in cleaned
    assert cleaned.count(b"free") == 4
    assert b"udta" not in cleaned and b"meta" not in cleaned and b"uuid" not in cleaned


def test_a_video_without_metadata_stays_the_same():
    source = video(box(b"trak", TRACK_HEADER))

    assert remove_metadata(source, "video/mp4") == source


def test_the_last_box_of_a_video_can_reach_the_end_or_say_more_than_there_is():
    open_ended = TYPE + struct.pack(">I4s", 0, b"udta") + PLACE
    cut = TYPE + box(b"udta", PLACE + DEVICE)[:-5]

    assert carries_nothing(remove_metadata(open_ended, "video/mp4"))
    assert PLACE not in remove_metadata(cut, "video/mp4")


def test_boxes_nested_without_end_do_not_break_the_reading():
    nested = b"".join(struct.pack(">I4s", 0, b"trak") for _ in range(5000))

    assert remove_metadata(nested, "video/mp4") == nested


@pytest.mark.parametrize(
    ("content_type", "data"),
    [
        pytest.param("image/jpeg", b"\xff\xd8\xff\xe0\x00\x40JFIF", id="jpeg-cut"),
        pytest.param("image/jpeg", b"\xff\xd8\xff\xe0\x00\x00", id="jpeg-impossible-length"),
        pytest.param("image/png", png()[:-20], id="png-cut"),
        pytest.param("image/webp", webp(b"VP8 \xff\x00\x00\x00abc"), id="webp-cut"),
        pytest.param("video/mp4", TYPE + struct.pack(">I4s", 3, b"moov"), id="video-impossible-size"),
    ],
)
def test_a_damaged_file_is_refused(content_type: str, data: bytes):
    with pytest.raises(ContentRejectedError, match=DAMAGED_FILE):
        remove_metadata(data, content_type)


@pytest.mark.parametrize(
    "broken",
    [
        b"",
        b"no es tiff",
        b"MM\x00*",
        b"MM\x00*\xff\xff\xff\xff",
        tiff(">", 0),
        tiff(">", 9),
        struct.pack(">4sIHHHII", b"MM\x00*", 8, 1, 0x0112, 4, 1, 6),
    ],
)
def test_an_orientation_that_cannot_be_read_is_upright(broken: bytes):
    assert read_orientation(broken) == 1


@pytest.mark.parametrize("content_type", ["application/pdf", "image/gif", "audio/ogg", None])
def test_other_types_stay_as_they_came(content_type: str | None):
    assert remove_metadata(DEVICE, content_type) is DEVICE


def media_storage(tmp_path: Path, **options) -> MediaStorage:
    return MediaStorage(
        storage=LocalObjectStorage(base_dir=str(tmp_path), public_base_url="", signing_secret="unused"),
        public_base_url="http://localhost:8000",
        url_prefix="/media/photos",
        allowed_content_types=("image/jpeg", "image/jpg"),
        **options,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("verify_signature", [True, False])
@pytest.mark.parametrize("content_type", ["image/jpeg", "image/jpg", "Image/JPEG; q=1"])
async def test_a_storage_that_strips_metadata_gives_back_the_clean_photo(
    tmp_path: Path, verify_signature: bool, content_type: str
):
    media = media_storage(tmp_path, verify_signature=verify_signature, strip_metadata=True)
    source = jpeg(JFIF, segment(0xE1, EXIF + tiff("<", 1)))

    upload = await media.read_validated_upload(BytesUpload(source, content_type))

    assert upload.data == jpeg(JFIF)
    assert await media.read_upload(BytesUpload(source, content_type)) == jpeg(JFIF)


def test_a_storage_that_strips_metadata_refuses_a_damaged_photo(tmp_path: Path):
    media = media_storage(tmp_path, verify_signature=True, strip_metadata=True)

    with pytest.raises(ValidationException) as exc:
        media.validate_upload(b"\xff\xd8\xff\xe1\x00\x40Exif", "image/jpeg")

    assert exc.value.detail == DAMAGED_FILE


def test_a_storage_keeps_the_metadata_unless_it_is_told_to_strip_it(tmp_path: Path):
    media = media_storage(tmp_path, verify_signature=True)
    source = jpeg(segment(0xE1, EXIF + tiff("<", 6)))

    assert media.strip_metadata is False
    assert media.validate_upload(source, "image/jpeg") is source


def test_build_media_storage_passes_strip_metadata(tmp_path: Path):
    settings = PersistenceKitSettings(
        stage="local",
        media_storage_provider="local",
        public_base_url="http://localhost:8000",
        local_media_storage_dir=str(tmp_path),
    )

    built = build_media_storage(settings, namespace="photos", url_prefix="/media/photos", strip_metadata=True)

    assert built.strip_metadata is True
    assert build_media_storage(settings, namespace="photos", url_prefix="/media/photos").strip_metadata is False
