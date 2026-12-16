import io
import struct
import wave
import zipfile
import zlib
from pathlib import Path

import pytest

from persistence_kit.api.exceptions import ValidationException
from persistence_kit.storage import BytesUpload, LocalObjectStorage, MediaStorage, ValidatedUpload
from persistence_kit.storage import content_types
from persistence_kit.storage.content_types import (
    ContentCheck,
    canonical_content_type,
    check_content,
    detect_content_type,
    family_of,
    is_detectable,
    is_plain_text,
    normalize_content_type,
)

OGG_OPUS = bytes.fromhex(
    "4f6767530002000000000000000079784796000000005e79af9901134f707573486561640101380180bb00000000004f"
)
WEBM_OPUS = bytes.fromhex(
    "1a45dfa39f4286810142f7810142f2810442f381084282847765626d42878104428581021853806701000000000029f7"
)
MKV_VIDEO = bytes.fromhex(
    "1a45dfa3a34286810142f7810142f2810442f381084282886d6174726f736b6142878104428581021853806701000000"
)
MP3_ID3 = bytes.fromhex(
    "49443304000000000023545353450000000f0000034c61766636322e31322e3130320000000000000000000000fffb40"
)
M4A_AAC = bytes.fromhex(
    "0000001c667479704d344120000002004d34412069736f6d69736f320000000866726565000023d26d646174de02004c"
)
ADTS_AAC = bytes.fromhex(
    "fff150401cfffcde02004c61766336322e32382e31303200026cac5b2a1a2416b1ace737c71d57b4ad571495355a543b"
)
AMR_NB = bytes.fromhex(
    "2321414d520a0480381fefeb69f58e00a9c68004ae3d32a77b5a34aad4919528048d3832a77b6d75c22f2922ae043e3d"
)
MP4_VIDEO = bytes.fromhex(
    "000000206674797069736f6d0000020069736f6d69736f32617663316d7034310000000866726565000003cc6d646174"
)
MOV_VIDEO = bytes.fromhex(
    "00000014667479707174202000000200717420200000000877696465000003cc6d646174000002a00605ffff9cdc45e9"
)
TIFF_IMAGE = bytes.fromhex(
    "49492a00080000000a000001040001000000100000000101040001000000100000000201030003000000860000000301"
)
BMP_IMAGE = bytes.fromhex(
    "424d360300000000000036000000280000001000000010000000010018000000000000030000c40e0000c40e00000000"
)
WEBP_IMAGE = bytes.fromhex(
    "524946463a00000057454250565038202e000000b001009d012a1000100001402625a00274ba0004300000fef1dc8ff8"
)
OLE2_DOCUMENT = bytes.fromhex("d0cf11e0a1b11ae1") + bytes(504)

DOCX = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
PPTX = "application/vnd.openxmlformats-officedocument.presentationml.presentation"
ODT = "application/vnd.oasis.opendocument.text"


def _png() -> bytes:
    def chunk(kind: bytes, body: bytes) -> bytes:
        return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", zlib.crc32(kind + body))

    header = struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0)
    pixels = zlib.compress(b"\x00\xff\x00\x00")
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", pixels) + chunk(b"IEND", b"")


def _wav() -> bytes:
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as target:
        target.setnchannels(1)
        target.setsampwidth(2)
        target.setframerate(16000)
        target.writeframes(bytes(3200))
    return buffer.getvalue()


def _ooxml(main_part: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", "<Types/>")
        archive.writestr("_rels/.rels", "<Relationships/>")
        archive.writestr(main_part, "<document/>")
    return buffer.getvalue()


def _odf(mimetype: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(zipfile.ZipInfo("mimetype"), mimetype)
        archive.writestr("content.xml", "<office/>")
    return buffer.getvalue()


def _zip() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("notes.txt", "hola")
    return buffer.getvalue()


PDF = b"%PDF-1.7\n1 0 obj\n<< /Type /Catalog >>\nendobj\ntrailer\n<< /Root 1 0 R >>\n%%EOF\n"
PNG = _png()
WAV = _wav()
DOCX_FILE = _ooxml("word/document.xml")
XLSX_FILE = _ooxml("xl/workbook.xml")
PPTX_FILE = _ooxml("ppt/presentation.xml")
ODT_FILE = _odf(ODT)
ZIP_FILE = _zip()

ACCEPTED = (
    ("audio/ogg", OGG_OPUS),
    ("audio/ogg; codecs=opus", OGG_OPUS),
    ("audio/opus", OGG_OPUS),
    ("application/ogg", OGG_OPUS),
    ("audio/webm", WEBM_OPUS),
    ("video/webm", WEBM_OPUS),
    ("video/x-matroska", MKV_VIDEO),
    ("audio/mpeg", MP3_ID3),
    ("audio/mp3", MP3_ID3),
    ("audio/mp4", M4A_AAC),
    ("audio/x-m4a", M4A_AAC),
    ("audio/aac", ADTS_AAC),
    ("audio/amr", AMR_NB),
    ("audio/wav", WAV),
    ("audio/x-wav", WAV),
    ("video/mp4", MP4_VIDEO),
    ("video/quicktime", MOV_VIDEO),
    ("audio/mp4", MP4_VIDEO),
    ("image/png", PNG),
    ("image/tiff", TIFF_IMAGE),
    ("image/bmp", BMP_IMAGE),
    ("image/webp", WEBP_IMAGE),
    ("application/pdf", PDF),
    (DOCX, DOCX_FILE),
    (XLSX, XLSX_FILE),
    (PPTX, PPTX_FILE),
    (ODT, ODT_FILE),
    ("application/zip", ZIP_FILE),
    ("application/zip", DOCX_FILE),
    ("application/x-zip-compressed", ZIP_FILE),
    ("application/msword", OLE2_DOCUMENT),
    ("application/vnd.ms-excel", OLE2_DOCUMENT),
    ("text/plain", "Hola, ¿cómo vas?\n".encode("utf-8")),
    ("text/plain; charset=utf-8", "﻿con BOM".encode("utf-8")),
    ("text/csv", "id,nombre\n1,Ñandú\n".encode("utf-8")),
    ("text/csv", "id,nombre\n1,Ñandú\n".encode("utf-8-sig")),
    ("text/csv", "id;nombre\n1;Ñandú\n".encode("cp1252")),
    ("text/csv", "id\tnombre\n1\tÑandú\n".encode("utf-16")),
    ("application/csv", "id;nombre\n1;Ñandú\n".encode("cp1252")),
    ("application/json", b'{"ok": true}'),
    ("application/ld+json", b'{"@context": "https://schema.org"}'),
    ("image/svg+xml", b'<svg xmlns="http://www.w3.org/2000/svg"/>'),
    ("text/vtt", b"WEBVTT\n\n00:00.000 --> 00:01.000\nHola\n"),
)

REJECTED = (
    ("audio/ogg", b"esto no es un audio"),
    ("audio/ogg", MP3_ID3),
    ("audio/opus", WEBM_OPUS),
    ("audio/webm", OGG_OPUS),
    ("audio/mpeg", OGG_OPUS),
    ("audio/mpeg", PNG),
    ("audio/mp4", WEBM_OPUS),
    ("audio/aac", MP3_ID3),
    ("audio/amr", b"#!AMR-WB\n" + bytes(40)),
    ("audio/wav", WEBP_IMAGE),
    ("video/quicktime", WEBM_OPUS),
    ("video/x-matroska", OGG_OPUS),
    ("image/tiff", BMP_IMAGE),
    ("image/bmp", PDF),
    (DOCX, PDF),
    (DOCX, OLE2_DOCUMENT),
    (XLSX, PNG),
    (ODT, MP3_ID3),
    ("application/zip", OLE2_DOCUMENT),
    ("application/msword", DOCX_FILE),
    ("application/vnd.ms-powerpoint", PDF),
    ("text/plain", b"hola\x00mundo"),
    ("text/plain", PNG),
    ("text/csv", b"id,nombre\n1,\x00"),
    ("text/csv", PNG),
    ("text/csv", XLSX_FILE),
    ("text/csv", b"\xff\xfe\x00\xd8"),
    ("text/csv", b"id;\x81\x8d"),
    ("text/plain", "Ñandú\n".encode("cp1252")),
    ("application/json", b'{"a": "\xff"}'),
    ("image/svg+xml", b"<svg>\x00</svg>"),
    ("text/vtt", b"WEBVTT\n\x00"),
)

UNVERIFIABLE = (
    ("application/octet-stream", b"\x01\x02\x03 bytes sin firma"),
    ("application/octet-stream", PDF),
    ("application/x-renglon-custom", b"cualquier cosa"),
    ("model/gltf-binary", b"glTF\x02\x00\x00\x00"),
    ("Application/X-Renglon-Custom; v=2", b"cualquier cosa"),
)


def _media(tmp_path: Path, allowed: tuple[str, ...], **overrides) -> MediaStorage:
    return MediaStorage(
        storage=LocalObjectStorage(base_dir=str(tmp_path), public_base_url="", signing_secret="unused"),
        public_base_url="http://localhost:8000",
        url_prefix="/media/files",
        allowed_content_types=allowed,
        verify_signature=overrides.pop("verify_signature", True),
        **overrides,
    )


@pytest.mark.parametrize(("content_type", "data"), ACCEPTED)
def test_verified_media_accepts_real_content_of_each_format(tmp_path: Path, content_type: str, data: bytes):
    media = _media(tmp_path, (normalize_content_type(content_type),))

    media.validate_upload(data, content_type)


@pytest.mark.parametrize(("content_type", "data"), REJECTED)
def test_verified_media_rejects_content_of_another_format(tmp_path: Path, content_type: str, data: bytes):
    media = _media(tmp_path, (normalize_content_type(content_type),))

    with pytest.raises(ValidationException) as exc:
        media.validate_upload(data, content_type)

    assert exc.value.detail == (
        f"El contenido del archivo no corresponde a su tipo ({normalize_content_type(content_type)})."
    )


@pytest.mark.parametrize(("content_type", "data"), REJECTED)
def test_unverified_media_still_accepts_any_content(tmp_path: Path, content_type: str, data: bytes):
    media = _media(tmp_path, (normalize_content_type(content_type),), verify_signature=False)

    media.validate_upload(data, content_type)


@pytest.mark.parametrize(("content_type", "data"), UNVERIFIABLE)
def test_verified_media_rejects_a_type_no_detector_recognizes(tmp_path: Path, content_type: str, data: bytes):
    normalized = normalize_content_type(content_type)
    media = _media(tmp_path, (normalized,))

    with pytest.raises(ValidationException) as exc:
        media.validate_upload(data, content_type)

    assert check_content(data, content_type) is ContentCheck.UNVERIFIABLE
    assert exc.value.detail == f"No es posible comprobar el contenido de un archivo de tipo {normalized}."


@pytest.mark.parametrize(("content_type", "data"), UNVERIFIABLE)
def test_unverified_media_still_accepts_a_type_no_detector_recognizes(
    tmp_path: Path, content_type: str, data: bytes
):
    media = _media(tmp_path, (normalize_content_type(content_type),), verify_signature=False)

    media.validate_upload(data, content_type)


@pytest.mark.asyncio
async def test_rejected_uploads_are_never_stored(tmp_path: Path):
    media = _media(tmp_path, ("application/octet-stream", "audio/ogg"))

    for data, content_type in ((b"\x01\x02", "application/octet-stream"), (PNG, "audio/ogg")):
        with pytest.raises(ValidationException):
            await media.read_validated_upload(BytesUpload(data, content_type))

    assert [path for path in tmp_path.rglob("*") if path.is_file()] == []


@pytest.mark.parametrize(
    ("content_type", "data"),
    [
        ("text/plain", "Hola, ¿cómo vas?\n".encode("utf-8")),
        ("text/markdown", "# Título\n".encode("utf-8")),
        ("application/x-ndjson", b'{"a": 1}\n'),
        ("application/vnd.renglon+json", b'{"ok": true}'),
        ("application/atom+xml", b"<feed/>"),
    ],
)
def test_valid_text_is_the_only_unsigned_content_that_passes(tmp_path: Path, content_type: str, data: bytes):
    media = _media(tmp_path, (content_type,))

    media.validate_upload(data, content_type)


@pytest.mark.parametrize(
    ("declared", "normalized"),
    [
        ("audio/ogg; codecs=opus", "audio/ogg"),
        ("Audio/OGG ; codecs=opus", "audio/ogg"),
        ("TEXT/CSV; charset=UTF-8", "text/csv"),
        ("  image/PNG  ", "image/png"),
        ("application/json;charset=utf-8", "application/json"),
        ("; codecs=opus", ""),
        ("", ""),
        (None, ""),
    ],
)
def test_normalize_content_type_drops_parameters_and_case(declared: str | None, normalized: str):
    assert normalize_content_type(declared) == normalized


@pytest.mark.parametrize(
    ("declared", "data"),
    [
        ("IMAGE/PNG", PNG),
        ("text/csv; charset=utf-8", b"id\n1\n"),
        ("audio/ogg; codecs=opus", OGG_OPUS),
        ("Application/PDF", PDF),
    ],
)
def test_any_type_is_allowed_after_dropping_parameters_and_case(tmp_path: Path, declared: str, data: bytes):
    media = _media(tmp_path, ("image/png", "text/csv", "audio/ogg", "application/pdf"))

    media.validate_upload(data, declared)


def test_allowed_content_types_are_normalized(tmp_path: Path):
    media = _media(tmp_path, ("Audio/OGG; codecs=opus", " Text/CSV ; charset=utf-8"))

    assert media.allowed_content_types == ("audio/ogg", "text/csv")
    with pytest.raises(ValidationException) as exc:
        media.validate_upload(OGG_OPUS, "audio/opus")

    assert exc.value.detail == "Tipo de archivo no permitido. Permitidos: audio/ogg, text/csv."


def test_a_type_made_only_of_parameters_is_not_allowed(tmp_path: Path):
    media = _media(tmp_path, ("audio/ogg",))

    with pytest.raises(ValidationException) as exc:
        media.validate_upload(OGG_OPUS, "; codecs=opus")

    assert exc.value.detail.startswith("Tipo de archivo no permitido.")


@pytest.mark.asyncio
async def test_read_upload_validates_bytes_already_in_memory(tmp_path: Path):
    media = _media(tmp_path, ("audio/ogg",), max_bytes=len(OGG_OPUS))

    assert await media.read_upload(BytesUpload(OGG_OPUS, "audio/ogg")) == OGG_OPUS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("data", "declared", "normalized"),
    [
        (OGG_OPUS, "audio/ogg; codecs=opus", "audio/ogg"),
        (DOCX_FILE, DOCX.upper(), DOCX),
        ("a,b\n".encode("utf-8"), "text/csv; charset=utf-8", "text/csv"),
    ],
)
async def test_read_validated_upload_returns_the_normalized_type_of_bytes_in_memory(
    tmp_path: Path, data: bytes, declared: str, normalized: str
):
    media = _media(tmp_path, ("audio/ogg", DOCX, "text/csv"))

    validated = await media.read_validated_upload(BytesUpload(data, declared))

    assert validated == ValidatedUpload(data=data, content_type=normalized)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("data", "declared", "detail"),
    [
        (b"esto no es un audio", "audio/ogg", "El contenido del archivo no corresponde a su tipo (audio/ogg)."),
        (PDF[:40], DOCX, f"El contenido del archivo no corresponde a su tipo ({DOCX})."),
        (OGG_OPUS + bytes(64), "audio/ogg", "El archivo excede el tamaño máximo"),
        (b"", "audio/ogg", "El archivo está vacío."),
        (OGG_OPUS, None, "Tipo de archivo no permitido."),
        (OGG_OPUS, "application/octet-stream", "Tipo de archivo no permitido."),
    ],
)
async def test_read_validated_upload_rejects_bad_bytes_in_memory(
    tmp_path: Path, data: bytes, declared: str | None, detail: str
):
    media = _media(tmp_path, ("audio/ogg", DOCX), max_bytes=len(OGG_OPUS))

    with pytest.raises(ValidationException) as exc:
        await media.read_validated_upload(BytesUpload(data, declared))

    assert exc.value.detail.startswith(detail)


@pytest.mark.asyncio
async def test_read_upload_reads_one_byte_past_the_limit_from_memory(tmp_path: Path):
    media = _media(tmp_path, ("audio/ogg",), max_bytes=10)
    upload = BytesUpload(OGG_OPUS, "audio/ogg")

    with pytest.raises(ValidationException):
        await media.read_upload(upload)

    assert await upload.read() == OGG_OPUS[11:]


@pytest.mark.asyncio
async def test_bytes_upload_reads_like_a_file():
    upload = BytesUpload(b"abcdef", "application/octet-stream")

    assert upload.content_type == "application/octet-stream"
    assert await upload.read(2) == b"ab"
    assert await upload.read() == b"cdef"
    assert await upload.read(4) == b""


@pytest.mark.asyncio
async def test_bytes_upload_without_a_type_has_none():
    upload = BytesUpload(b"abc")

    assert upload.content_type is None
    assert await upload.read(-1) == b"abc"


@pytest.mark.asyncio
async def test_validated_bytes_from_memory_can_be_stored_with_their_type(tmp_path: Path):
    media = _media(tmp_path, (DOCX,))
    validated = await media.read_validated_upload(BytesUpload(DOCX_FILE, DOCX))

    await media.upload("docs/a", validated.data, validated.content_type)

    assert await media.content_type_of("docs/a") == DOCX
    assert await media.read("docs/a") == DOCX_FILE


def test_a_registered_signature_makes_a_custom_type_checkable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setitem(content_types.CONTENT_SIGNATURES, "model/gltf-binary", (((0, b"glTF"),),))
    media = _media(tmp_path, ("model/gltf-binary",))

    media.validate_upload(b"glTF\x02\x00\x00\x00", "model/gltf-binary")
    with pytest.raises(ValidationException) as exc:
        media.validate_upload(b"PLY\n", "model/gltf-binary")

    assert exc.value.detail == "El contenido del archivo no corresponde a su tipo (model/gltf-binary)."


def test_a_registered_family_accepts_its_sibling_types(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        content_types,
        "CONTENT_FAMILIES",
        content_types.CONTENT_FAMILIES + (frozenset({"image/tiff", "image/x-canon-cr2"}),),
    )

    assert check_content(TIFF_IMAGE, "image/x-canon-cr2") is ContentCheck.MATCHES


@pytest.mark.parametrize(
    ("alias", "canonical"),
    [
        ("image/jpg", "image/jpeg"),
        ("image/apng", "image/png"),
        ("AUDIO/X-WAV", "audio/wav"),
        ("audio/x-m4a; codecs=mp4a", "audio/mp4"),
        ("application/x-zip-compressed", "application/zip"),
        ("audio/ogg", "audio/ogg"),
    ],
)
def test_canonical_content_type_resolves_aliases(alias: str, canonical: str):
    assert canonical_content_type(alias) == canonical


@pytest.mark.parametrize(
    ("data", "detected"),
    [
        (OGG_OPUS, "audio/ogg"),
        (WAV, "audio/wav"),
        (M4A_AAC, "audio/mp4"),
        (DOCX_FILE, DOCX),
        (PNG, "image/png"),
        (b"hola", None),
    ],
)
def test_detect_content_type_reads_the_bytes(data: bytes, detected: str | None):
    assert detect_content_type(data) == detected


def test_families_group_types_that_share_a_container():
    assert "audio/opus" in family_of("audio/ogg")
    assert "audio/webm" in family_of("video/x-matroska")
    assert DOCX in family_of("application/zip")
    assert family_of("image/png") == frozenset({"image/png"})


@pytest.mark.parametrize(
    ("content_type", "detectable"),
    [
        ("audio/ogg", True),
        ("audio/opus", True),
        ("audio/webm", True),
        (DOCX, True),
        ("application/octet-stream", False),
        ("text/plain", False),
        ("model/gltf-binary", False),
    ],
)
def test_is_detectable_knows_which_types_the_detector_recognizes(content_type: str, detectable: bool):
    assert is_detectable(content_type) is detectable


@pytest.mark.parametrize(
    ("data", "plain"),
    [
        (b"hola", True),
        ("Ñandú".encode("utf-8"), True),
        (b"", True),
        (b"a\x00b", False),
        ("Ñandú".encode("latin-1"), False),
    ],
)
def test_is_plain_text_requires_utf8_without_nul(data: bytes, plain: bool):
    assert is_plain_text(data) is plain
