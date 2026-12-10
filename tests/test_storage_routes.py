import io
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from fastapi.responses import FileResponse, RedirectResponse

from persistence_kit.api import handle_service_errors
from persistence_kit.api.exceptions import NotFoundException
from persistence_kit.settings import PersistenceKitSettings
from persistence_kit.storage import (
    MediaStorage,
    build_local_export_storage_router,
    build_media_storage,
    get_export_storage,
    guess_export_media_type,
    serve_local_export,
    serve_local_media,
    serve_media_object,
)
import persistence_kit.storage.factory as factory_mod
import persistence_kit.storage.s3 as s3_mod

SVG_POLICY = "default-src 'none'; img-src data:; style-src 'unsafe-inline'; sandbox"


@pytest.mark.asyncio
async def test_serve_local_export_serves_file_with_valid_token(tmp_path):
    settings = PersistenceKitSettings(
        local_export_storage_dir=str(tmp_path),
        public_base_url="http://localhost:8000",
    )
    storage = get_export_storage(settings)
    key = "exports/test/report.csv"
    await storage.upload(key, b"header\nvalue\n", "text/csv")
    token = (await storage.generate_presigned_url(key)).split("token=", maxsplit=1)[1]

    response = await serve_local_export(
        settings_provider=lambda: settings,
        key=key,
        token=token,
    )

    assert response.status_code == 200
    assert response.media_type == "text/csv"
    assert Path(response.path).read_bytes() == b"header\nvalue\n"


@pytest.mark.asyncio
async def test_serve_local_export_requires_auth_or_valid_token(tmp_path):
    settings = PersistenceKitSettings(local_export_storage_dir=str(tmp_path))

    with pytest.raises(HTTPException) as err:
        await serve_local_export(
            settings_provider=lambda: settings,
            key="exports/test/report.csv",
        )

    assert err.value.status_code == 401


@pytest.mark.asyncio
async def test_serve_local_export_uses_authorizer_for_authenticated_user(tmp_path):
    settings = PersistenceKitSettings(local_export_storage_dir=str(tmp_path))
    storage = get_export_storage(settings)
    key = "exports/test/report.csv"
    await storage.upload(key, b"header\nvalue\n", "text/csv")
    calls = []
    user = object()

    def authorize_download(received_key, received_user):
        calls.append((received_key, received_user))

    response = await serve_local_export(
        settings_provider=lambda: settings,
        key=key,
        current_user=user,
        authorize_download=authorize_download,
    )

    assert response.status_code == 200
    assert calls == [(key, user)]


@pytest.mark.asyncio
async def test_serve_local_export_returns_404_for_missing_file(tmp_path):
    settings = PersistenceKitSettings(local_export_storage_dir=str(tmp_path))
    storage = get_export_storage(settings)
    key = "exports/test/missing.csv"
    token = (await storage.generate_presigned_url(key)).split("token=", maxsplit=1)[1]

    with pytest.raises(HTTPException) as err:
        await serve_local_export(
            settings_provider=lambda: settings,
            key=key,
            token=token,
        )

    assert err.value.status_code == 404


def test_guess_export_media_type():
    assert (
        guess_export_media_type(Path("file.xlsx"))
        == "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
    assert guess_export_media_type(Path("file.csv")) == "text/csv"
    assert guess_export_media_type(Path("file.bin")) == "application/octet-stream"


def test_build_local_export_storage_router_registers_local_route():
    router = build_local_export_storage_router(
        settings_provider=lambda: PersistenceKitSettings(),
    )

    assert any(route.path == "/exports/local/{key:path}" for route in router.routes)


@pytest.fixture
def reset_media_factory_caches():
    factory_mod._local_media_object_storage_cached.cache_clear()
    factory_mod._s3_media_object_storage_cached.cache_clear()
    yield
    factory_mod._local_media_object_storage_cached.cache_clear()
    factory_mod._s3_media_object_storage_cached.cache_clear()


@pytest.mark.asyncio
async def test_serve_media_object_returns_file_response_for_local_backend(
    tmp_path: Path, reset_media_factory_caches
):
    settings = PersistenceKitSettings(
        local_media_storage_dir=str(tmp_path),
        media_storage_provider="local",
    )
    storage = build_media_storage(
        settings, namespace="product_images", url_prefix="/media/product_images"
    )
    await storage.upload("abc/main.png", b"png-bytes", "image/png")

    response = await serve_media_object(storage, "abc/main.png", media_type="image/png")

    assert isinstance(response, FileResponse)
    assert response.media_type == "image/png"


def _local_media(tmp_path: Path) -> MediaStorage:
    settings = PersistenceKitSettings(
        local_media_storage_dir=str(tmp_path),
        media_storage_provider="local",
    )
    return build_media_storage(
        settings, namespace="product_images", url_prefix="/media/product_images"
    )


@pytest.mark.asyncio
async def test_serve_media_object_uses_the_stored_type_when_unspecified(
    tmp_path: Path, reset_media_factory_caches
):
    storage = _local_media(tmp_path)
    await storage.upload("abc/main", b"x", "image/png")

    response = await serve_media_object(storage, "abc/main")

    assert isinstance(response, FileResponse)
    assert response.media_type == "image/png"
    assert "content-disposition" not in response.headers


@pytest.mark.asyncio
async def test_serve_media_object_prefers_the_explicit_media_type(
    tmp_path: Path, reset_media_factory_caches
):
    storage = _local_media(tmp_path)
    await storage.upload("abc/main", b"x", "image/png")

    response = await serve_media_object(storage, "abc/main", media_type="image/webp")

    assert response.media_type == "image/webp"


@pytest.mark.asyncio
async def test_serve_media_object_keeps_octet_stream_for_uploads_without_type(
    tmp_path: Path, reset_media_factory_caches
):
    storage = _local_media(tmp_path)
    await storage.upload("abc/main.png", b"x")

    response = await serve_media_object(storage, "abc/main.png")

    assert response.media_type == "application/octet-stream"


@pytest.mark.asyncio
async def test_serve_media_object_guesses_the_type_of_files_saved_before_types_were_kept(
    tmp_path: Path, reset_media_factory_caches
):
    storage = _local_media(tmp_path)
    storage.object_storage.get_file_path("abc/main.webp").write_bytes(b"x")

    response = await serve_media_object(storage, "abc/main.webp")

    assert response.media_type == "image/webp"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content_type",
    [
        "text/html",
        "text/html; charset=utf-8",
        "application/xhtml+xml",
        "text/xml",
        "Application/XML",
    ],
)
async def test_serve_media_object_sends_stored_active_content_as_attachment(
    tmp_path: Path, reset_media_factory_caches, content_type: str
):
    storage = _local_media(tmp_path)
    await storage.upload("abc/page", b"<svg/>", content_type)

    response = await serve_media_object(storage, "abc/page")

    assert response.media_type == content_type
    assert response.headers["content-disposition"] == 'attachment; filename="page"'


async def _serve_export(settings: PersistenceKitSettings, key: str) -> FileResponse:
    return await serve_local_export(
        settings_provider=lambda: settings,
        key=key,
        current_user=object(),
    )


@pytest.mark.asyncio
async def test_serve_local_export_uses_the_stored_type(tmp_path: Path):
    settings = PersistenceKitSettings(local_export_storage_dir=str(tmp_path))
    storage = get_export_storage(settings)
    await storage.upload("exports/test/report.pdf", b"%PDF-1.7", "application/pdf")

    response = await _serve_export(settings, "exports/test/report.pdf")

    assert response.media_type == "application/pdf"
    assert response.headers["content-disposition"] == 'attachment; filename="report.pdf"'


@pytest.mark.asyncio
async def test_serve_local_export_falls_back_to_the_extension_for_uploads_without_type(
    tmp_path: Path,
):
    settings = PersistenceKitSettings(local_export_storage_dir=str(tmp_path))
    storage = get_export_storage(settings)
    await storage.upload("exports/test/report.xlsx", b"fake-xlsx")

    response = await _serve_export(settings, "exports/test/report.xlsx")

    assert response.media_type == (
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("exports/test/report.csv", "text/csv"),
        ("exports/test/report.bin", "application/octet-stream"),
    ],
)
async def test_serve_local_export_keeps_serving_files_saved_before_types_were_kept(
    tmp_path: Path, key: str, expected: str
):
    settings = PersistenceKitSettings(local_export_storage_dir=str(tmp_path))
    get_export_storage(settings).get_file_path(key).write_bytes(b"legacy")

    response = await _serve_export(settings, key)

    assert response.media_type == expected


@pytest.mark.asyncio
async def test_serve_media_object_raises_404_when_local_file_missing(
    tmp_path: Path, reset_media_factory_caches
):
    settings = PersistenceKitSettings(
        local_media_storage_dir=str(tmp_path),
        media_storage_provider="local",
    )
    storage = build_media_storage(
        settings, namespace="product_images", url_prefix="/media/product_images"
    )

    with pytest.raises(NotFoundException) as exc:
        await serve_media_object(storage, "abc/missing.png")

    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_serve_media_object_keeps_404_inside_handle_service_errors(
    tmp_path: Path, reset_media_factory_caches
):
    settings = PersistenceKitSettings(
        local_media_storage_dir=str(tmp_path),
        media_storage_provider="local",
    )
    storage = build_media_storage(
        settings, namespace="product_images", url_prefix="/media/product_images"
    )

    @handle_service_errors
    async def download():
        return await serve_media_object(storage, "abc/missing.png")

    with pytest.raises(NotFoundException) as exc:
        await download()

    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_serve_media_object_redirects_for_non_local_backend(monkeypatch, reset_media_factory_caches):
    class FakeS3Client:
        def __init__(self):
            self.presign_calls = []

        def generate_presigned_url(self, operation_name, *, Params, ExpiresIn):
            self.presign_calls.append({"operation_name": operation_name, "Params": Params, "ExpiresIn": ExpiresIn})
            return "https://example.com/signed?token=abc"

    fake_client = FakeS3Client()
    monkeypatch.setattr(s3_mod, "boto3", SimpleNamespace(client=lambda service_name, region_name: fake_client))

    settings = PersistenceKitSettings(
        media_storage_provider="s3",
        aws_s3_media_bucket="my-media",
        aws_region="us-east-1",
    )
    storage = build_media_storage(
        settings, namespace="product_images", url_prefix="/media/product_images"
    )

    response = await serve_media_object(storage, "abc/main.png")

    assert isinstance(response, RedirectResponse)
    assert response.headers["location"] == "https://example.com/signed?token=abc"


class _FakeStoredObjects:
    def __init__(self, objects):
        self.objects = objects

    def get_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise s3_mod.ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key][0])}

    def head_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise s3_mod.ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentType": self.objects[Key][1]}


def _s3_media_storage(monkeypatch, objects):
    fake_client = _FakeStoredObjects(objects)
    monkeypatch.setattr(
        s3_mod, "boto3", SimpleNamespace(client=lambda service_name, region_name: fake_client)
    )
    settings = PersistenceKitSettings(
        media_storage_provider="s3",
        aws_s3_media_bucket="my-media",
        aws_region="us-east-1",
    )
    return build_media_storage(settings, namespace="signatures", url_prefix="/media/signatures")


@pytest.mark.asyncio
async def test_serve_media_object_without_redirect_sends_the_s3_bytes(
    monkeypatch, reset_media_factory_caches
):
    storage = _s3_media_storage(monkeypatch, {"signatures/abc/firma.png": (b"png", "image/png")})

    response = await serve_media_object(storage, "abc/firma.png", redirect=False)

    assert not isinstance(response, RedirectResponse)
    assert response.body == b"png"
    assert response.media_type == "image/png"
    assert "content-disposition" not in response.headers


@pytest.mark.asyncio
async def test_serve_media_object_without_redirect_keeps_the_requested_type(
    monkeypatch, reset_media_factory_caches
):
    storage = _s3_media_storage(
        monkeypatch, {"signatures/abc/doc.bin": (b"%PDF", "application/octet-stream")}
    )

    response = await serve_media_object(
        storage, "abc/doc.bin", media_type="application/pdf", redirect=False
    )

    assert (response.body, response.media_type) == (b"%PDF", "application/pdf")


@pytest.mark.asyncio
async def test_serve_media_object_without_redirect_sends_active_content_as_attachment(
    monkeypatch, reset_media_factory_caches
):
    storage = _s3_media_storage(
        monkeypatch, {"signatures/abc/pagina.html": (b"<html/>", "text/html")}
    )

    response = await serve_media_object(storage, "abc/pagina.html", redirect=False)

    assert response.headers["content-disposition"] == 'attachment; filename="pagina.html"'
    assert "content-security-policy" not in response.headers


@pytest.mark.asyncio
async def test_serve_media_object_without_redirect_shows_an_svg_inside_a_sandbox(
    monkeypatch, reset_media_factory_caches
):
    storage = _s3_media_storage(
        monkeypatch, {"signatures/abc/dibujo.svg": (b"<svg/>", "image/svg+xml")}
    )

    response = await serve_media_object(storage, "abc/dibujo.svg", redirect=False)

    assert (response.body, response.media_type) == (b"<svg/>", "image/svg+xml")
    assert "content-disposition" not in response.headers
    assert response.headers["content-security-policy"] == SVG_POLICY
    assert response.headers["x-content-type-options"] == "nosniff"


@pytest.mark.asyncio
async def test_serve_media_object_without_redirect_answers_404_for_a_missing_key(
    monkeypatch, reset_media_factory_caches
):
    storage = _s3_media_storage(monkeypatch, {})

    with pytest.raises(NotFoundException):
        await serve_media_object(storage, "abc/nada.png", redirect=False)


DOCX_TYPE = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
INLINE_TYPES = [
    "image/png",
    "image/jpeg",
    "image/webp",
    "application/pdf",
    "audio/ogg",
    "audio/mpeg",
    "video/mp4",
    "video/webm",
    "Image/PNG; foo=bar",
]
ATTACHMENT_TYPES = [
    "application/octet-stream",
    DOCX_TYPE,
    "application/zip",
    "application/msword",
    "text/plain",
    "text/csv",
    "application/json",
    "application/javascript",
    "text/html",
]


@pytest.mark.asyncio
@pytest.mark.parametrize("content_type", INLINE_TYPES)
async def test_local_images_pdf_audio_and_video_are_shown_inline_with_nosniff(
    tmp_path: Path, reset_media_factory_caches, content_type: str
):
    storage = _local_media(tmp_path)
    await storage.upload("abc/archivo", b"x", content_type)

    response = await serve_media_object(storage, "abc/archivo")

    assert response.headers["x-content-type-options"] == "nosniff"
    assert "content-disposition" not in response.headers


@pytest.mark.asyncio
@pytest.mark.parametrize("content_type", ATTACHMENT_TYPES)
async def test_local_files_of_any_other_type_go_out_as_attachments_with_nosniff(
    tmp_path: Path, reset_media_factory_caches, content_type: str
):
    storage = _local_media(tmp_path)
    await storage.upload("abc/archivo", b"x", content_type)

    response = await serve_media_object(storage, "abc/archivo")

    assert response.media_type == content_type
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["content-disposition"] == 'attachment; filename="archivo"'
    assert "content-security-policy" not in response.headers


@pytest.mark.asyncio
@pytest.mark.parametrize("content_type", ["image/svg+xml", "Image/SVG+XML; charset=utf-8"])
async def test_a_local_svg_is_shown_inline_inside_a_sandbox_that_runs_nothing(
    tmp_path: Path, reset_media_factory_caches, content_type: str
):
    storage = _local_media(tmp_path)
    await storage.upload("abc/logo.svg", b"<svg/>", content_type)

    response = await serve_media_object(storage, "abc/logo.svg")

    assert response.media_type == content_type
    assert "content-disposition" not in response.headers
    assert response.headers["content-security-policy"] == SVG_POLICY
    assert response.headers["x-content-type-options"] == "nosniff"


@pytest.mark.asyncio
async def test_the_sandbox_follows_the_type_sent(tmp_path: Path, reset_media_factory_caches):
    storage = _local_media(tmp_path)
    await storage.upload("abc/logo", b"<svg/>", "image/svg+xml")

    as_svg = await serve_media_object(storage, "abc/logo", media_type="image/svg+xml")
    as_png = await serve_media_object(storage, "abc/logo", media_type="image/png")
    signed = await serve_local_media(
        storage, "abc/logo", storage.object_storage.generate_download_token("abc/logo")
    )

    assert as_svg.headers["content-security-policy"] == SVG_POLICY
    assert signed.headers["content-security-policy"] == SVG_POLICY
    assert "content-security-policy" not in as_png.headers


@pytest.mark.asyncio
async def test_the_type_sent_decides_the_disposition(tmp_path: Path, reset_media_factory_caches):
    storage = _local_media(tmp_path)
    await storage.upload("abc/acta", b"%PDF-1.7", "application/pdf")

    as_word = await serve_media_object(storage, "abc/acta", media_type=DOCX_TYPE)
    as_pdf = await serve_media_object(storage, "abc/acta", media_type="application/pdf")

    assert as_word.headers["content-disposition"] == 'attachment; filename="acta"'
    assert "content-disposition" not in as_pdf.headers


@pytest.mark.asyncio
async def test_an_app_can_still_replace_the_default_disposition(tmp_path: Path, reset_media_factory_caches):
    storage = _local_media(tmp_path)
    await storage.upload("abc/acta.docx", b"PK", DOCX_TYPE)

    response = await serve_media_object(storage, "abc/acta.docx", media_type=DOCX_TYPE)
    response.headers["Content-Disposition"] = "inline; filename*=utf-8''acta.docx"

    assert response.headers.getlist("content-disposition") == ["inline; filename*=utf-8''acta.docx"]
    assert response.headers["x-content-type-options"] == "nosniff"


@pytest.mark.asyncio
async def test_a_name_outside_ascii_is_encoded_in_the_attachment(tmp_path: Path, reset_media_factory_caches):
    storage = _local_media(tmp_path)
    await storage.upload("abc/año 1.docx", b"PK", DOCX_TYPE)

    response = await serve_media_object(storage, "abc/año 1.docx")

    assert response.headers["content-disposition"] == "attachment; filename*=utf-8''a%C3%B1o%201.docx"


@pytest.mark.asyncio
async def test_signed_local_media_is_sent_with_nosniff(tmp_path: Path, reset_media_factory_caches):
    storage = _local_media(tmp_path)
    await storage.upload("abc/nota.ogg", b"OggS", "audio/ogg")
    token = storage.object_storage.generate_download_token("abc/nota.ogg")

    response = await serve_local_media(storage, "abc/nota.ogg", token)

    assert response.headers["x-content-type-options"] == "nosniff"
    assert "content-disposition" not in response.headers


@pytest.mark.asyncio
async def test_local_exports_are_sent_with_nosniff(tmp_path: Path):
    settings = PersistenceKitSettings(local_export_storage_dir=str(tmp_path))
    await get_export_storage(settings).upload("exports/test/report.csv", b"a,b", "text/csv")

    response = await _serve_export(settings, "exports/test/report.csv")

    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["content-disposition"] == 'attachment; filename="report.csv"'
    assert "content-security-policy" not in response.headers


@pytest.mark.asyncio
async def test_a_local_svg_export_carries_the_sandbox_too(tmp_path: Path):
    settings = PersistenceKitSettings(local_export_storage_dir=str(tmp_path))
    await get_export_storage(settings).upload("exports/test/grafico.svg", b"<svg/>", "image/svg+xml")

    response = await _serve_export(settings, "exports/test/grafico.svg")

    assert response.headers["content-disposition"] == 'attachment; filename="grafico.svg"'
    assert response.headers["content-security-policy"] == SVG_POLICY
    assert response.headers["x-content-type-options"] == "nosniff"


class _FakePresigner:
    def generate_presigned_url(self, operation_name, *, Params, ExpiresIn):
        return f"https://bucket.example.com/{Params['Key']}?sig=abc"


def _fake_s3_factory(client):
    def build(service_name, region_name):
        return client

    return build


@pytest.mark.asyncio
async def test_the_redirect_to_s3_is_sent_with_nosniff(monkeypatch, reset_media_factory_caches):
    monkeypatch.setattr(s3_mod, "boto3", SimpleNamespace(client=_fake_s3_factory(_FakePresigner())))
    settings = PersistenceKitSettings(
        media_storage_provider="s3", aws_s3_media_bucket="my-media", aws_region="us-east-1"
    )
    storage = build_media_storage(settings, namespace="docs", url_prefix="/media/docs")

    response = await serve_media_object(storage, "abc/acta.docx")

    assert isinstance(response, RedirectResponse)
    assert response.headers["location"] == "https://bucket.example.com/docs/abc/acta.docx?sig=abc"
    assert response.headers["x-content-type-options"] == "nosniff"


@pytest.mark.asyncio
@pytest.mark.parametrize("content_type", INLINE_TYPES)
async def test_proxied_images_pdf_audio_and_video_are_shown_inline(
    monkeypatch, reset_media_factory_caches, content_type: str
):
    storage = _s3_media_storage(monkeypatch, {"signatures/abc/archivo": (b"x", content_type)})

    response = await serve_media_object(storage, "abc/archivo", redirect=False)

    assert response.headers["x-content-type-options"] == "nosniff"
    assert "content-disposition" not in response.headers


@pytest.mark.asyncio
@pytest.mark.parametrize("content_type", ATTACHMENT_TYPES)
async def test_proxied_files_of_any_other_type_go_out_as_attachments(
    monkeypatch, reset_media_factory_caches, content_type: str
):
    storage = _s3_media_storage(monkeypatch, {"signatures/abc/archivo": (b"x", content_type)})

    response = await serve_media_object(storage, "abc/archivo", redirect=False)

    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["content-disposition"] == 'attachment; filename="archivo"'


@pytest.mark.asyncio
async def test_a_proxied_file_sent_with_another_type_follows_that_type(monkeypatch, reset_media_factory_caches):
    storage = _s3_media_storage(monkeypatch, {"signatures/abc/doc.bin": (b"%PDF", "application/octet-stream")})

    as_pdf = await serve_media_object(storage, "abc/doc.bin", media_type="application/pdf", redirect=False)
    as_word = await serve_media_object(storage, "abc/doc.bin", media_type=DOCX_TYPE, redirect=False)

    assert "content-disposition" not in as_pdf.headers
    assert as_word.headers["content-disposition"] == 'attachment; filename="doc.bin"'


@pytest.mark.asyncio
async def test_a_proxied_name_outside_ascii_is_encoded_in_the_attachment(monkeypatch, reset_media_factory_caches):
    storage = _s3_media_storage(monkeypatch, {"signatures/abc/acta año.docx": (b"PK", DOCX_TYPE)})

    response = await serve_media_object(storage, "abc/acta año.docx", redirect=False)

    assert response.headers["content-disposition"] == "attachment; filename*=utf-8''acta%20a%C3%B1o.docx"
