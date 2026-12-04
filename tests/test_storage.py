from pathlib import Path
from types import SimpleNamespace

import pytest

from persistence_kit.storage import (
    LocalObjectStorage,
    S3ObjectStorage,
    StorageConfigError,
    StorageError,
    StoragePresignError,
    StorageUploadError,
)
import persistence_kit.storage.s3 as s3_mod


class FakeClientError(Exception):
    pass


class FakeS3Client:
    def __init__(self) -> None:
        self.put_calls: list[dict] = []
        self.upload_fileobj_calls: list[dict] = []
        self.presign_calls: list[dict] = []
        self.delete_calls: list[dict] = []
        self.paginate_calls: list[dict] = []
        self.put_error: Exception | None = None
        self.upload_fileobj_error: Exception | None = None
        self.presign_error: Exception | None = None
        self.delete_error: Exception | None = None
        self.list_error: Exception | None = None
        self.list_pages: list[list[dict]] = []

    def put_object(self, **kwargs) -> None:
        self.put_calls.append(kwargs)
        if self.put_error is not None:
            raise self.put_error

    def upload_fileobj(self, **kwargs) -> None:
        body = kwargs["Fileobj"].read()
        self.upload_fileobj_calls.append(
            {
                "Bucket": kwargs["Bucket"],
                "Key": kwargs["Key"],
                "ExtraArgs": kwargs["ExtraArgs"],
                "Body": body,
            }
        )
        if self.upload_fileobj_error is not None:
            raise self.upload_fileobj_error

    def generate_presigned_url(self, operation_name: str, *, Params: dict, ExpiresIn: int) -> str:
        self.presign_calls.append(
            {
                "operation_name": operation_name,
                "Params": Params,
                "ExpiresIn": ExpiresIn,
            }
        )
        if self.presign_error is not None:
            raise self.presign_error
        return "https://example.com/presigned"

    def delete_object(self, **kwargs) -> None:
        self.delete_calls.append(kwargs)
        if self.delete_error is not None:
            raise self.delete_error

    def get_paginator(self, name: str):
        client = self

        class _Paginator:
            def paginate(self, **kwargs):
                client.paginate_calls.append({"name": name, **kwargs})
                if client.list_error is not None:
                    raise client.list_error
                for page in client.list_pages or [[]]:
                    yield {"Contents": page}

        return _Paginator()


@pytest.fixture
def fake_s3_client(monkeypatch) -> FakeS3Client:
    client = FakeS3Client()
    monkeypatch.setattr(s3_mod, "ClientError", FakeClientError)
    monkeypatch.setattr(
        s3_mod,
        "boto3",
        SimpleNamespace(client=lambda service_name, region_name: client),
    )
    return client


@pytest.mark.asyncio
async def test_local_storage_uploads_bytes_and_signs_download_url(tmp_path: Path):
    storage = LocalObjectStorage(
        base_dir=str(tmp_path),
        public_base_url="http://localhost:8000",
        signing_secret="test-secret",
    )

    key = await storage.upload("exports/report.csv", b"id,name\n1,Ada\n", "text/csv")
    url = await storage.generate_presigned_url(key)
    token = url.split("token=", maxsplit=1)[1]

    assert key == "exports/report.csv"
    assert (tmp_path / "exports" / "report.csv").read_bytes() == b"id,name\n1,Ada\n"
    assert url.startswith("http://localhost:8000/api/v1/exports/local/exports/report.csv?token=")
    assert storage.validate_download_token(key, token) is True
    assert storage.validate_download_token("exports/other.csv", token) is False


def test_local_storage_rejects_parent_traversal(tmp_path: Path):
    storage = LocalObjectStorage(
        base_dir=str(tmp_path),
        public_base_url="http://localhost:8000",
        signing_secret="test-secret",
    )

    with pytest.raises(ValueError) as exc:
        storage.get_file_path("../escape.txt")

    assert "Ruta de exportacion invalida" in str(exc.value)


def test_s3_storage_requires_boto3(monkeypatch):
    monkeypatch.setattr(s3_mod, "boto3", None)

    with pytest.raises(StorageConfigError):
        S3ObjectStorage(bucket="exports", region="us-east-1")


@pytest.mark.asyncio
async def test_s3_storage_uploads_bytes(fake_s3_client: FakeS3Client):
    storage = S3ObjectStorage(bucket="exports", region="us-east-1")

    key = await storage.upload("reports/file.csv", b"a,b\n1,2\n", "text/csv")

    assert key == "reports/file.csv"
    assert fake_s3_client.put_calls == [
        {
            "Bucket": "exports",
            "Key": "reports/file.csv",
            "Body": b"a,b\n1,2\n",
            "ContentType": "text/csv",
            "ContentDisposition": "attachment",
        }
    ]


@pytest.mark.asyncio
async def test_s3_storage_upload_errors_are_domain_errors(fake_s3_client: FakeS3Client):
    fake_s3_client.put_error = FakeClientError("boom")
    storage = S3ObjectStorage(bucket="exports", region="us-east-1")

    with pytest.raises(StorageUploadError):
        await storage.upload("reports/file.csv", b"data")


@pytest.mark.asyncio
async def test_s3_storage_uploads_file(tmp_path: Path, fake_s3_client: FakeS3Client):
    source = tmp_path / "report.xlsx"
    source.write_bytes(b"fake-xlsx")
    storage = S3ObjectStorage(bucket="exports", region="us-east-1")

    key = await storage.upload_file("reports/file.xlsx", source, "application/vnd.test")

    assert key == "reports/file.xlsx"
    assert fake_s3_client.upload_fileobj_calls == [
        {
            "Bucket": "exports",
            "Key": "reports/file.xlsx",
            "ExtraArgs": {"ContentType": "application/vnd.test", "ContentDisposition": "attachment"},
            "Body": b"fake-xlsx",
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content_type",
    ["image/png", "application/pdf", "audio/ogg", "video/mp4", "Image/JPEG; q=1"],
)
async def test_s3_storage_lets_images_pdf_audio_and_video_show_inline(
    tmp_path: Path, fake_s3_client: FakeS3Client, content_type: str
):
    source = tmp_path / "file"
    source.write_bytes(b"x")
    storage = S3ObjectStorage(bucket="media", region="us-east-1")

    await storage.upload("a", b"x", content_type)
    await storage.upload_file("b", source, content_type)

    assert "ContentDisposition" not in fake_s3_client.put_calls[0]
    assert fake_s3_client.upload_fileobj_calls[0]["ExtraArgs"] == {"ContentType": content_type}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content_type",
    ["application/octet-stream", "text/html", "image/svg+xml", "application/zip", "text/plain"],
)
async def test_s3_storage_marks_anything_else_as_an_attachment(
    tmp_path: Path, fake_s3_client: FakeS3Client, content_type: str
):
    source = tmp_path / "file"
    source.write_bytes(b"x")
    storage = S3ObjectStorage(bucket="media", region="us-east-1")

    await storage.upload("a", b"x", content_type)
    await storage.upload_file("b", source, content_type)

    assert fake_s3_client.put_calls[0]["ContentDisposition"] == "attachment"
    assert fake_s3_client.upload_fileobj_calls[0]["ExtraArgs"]["ContentDisposition"] == "attachment"


@pytest.mark.asyncio
async def test_s3_storage_presigns_url(fake_s3_client: FakeS3Client):
    storage = S3ObjectStorage(bucket="exports", region="us-east-1")

    url = await storage.generate_presigned_url("reports/file.xlsx", expires_in=120)

    assert url == "https://example.com/presigned"
    assert fake_s3_client.presign_calls == [
        {
            "operation_name": "get_object",
            "Params": {"Bucket": "exports", "Key": "reports/file.xlsx"},
            "ExpiresIn": 120,
        }
    ]


@pytest.mark.asyncio
async def test_s3_storage_presign_errors_are_domain_errors(fake_s3_client: FakeS3Client):
    fake_s3_client.presign_error = FakeClientError("boom")
    storage = S3ObjectStorage(bucket="exports", region="us-east-1")

    with pytest.raises(StoragePresignError):
        await storage.generate_presigned_url("reports/file.xlsx")


@pytest.mark.asyncio
async def test_local_storage_delete_removes_file_and_empty_parent(tmp_path: Path):
    storage = LocalObjectStorage(
        base_dir=str(tmp_path),
        public_base_url="http://localhost:8000",
        signing_secret="test-secret",
    )
    await storage.upload("scope-a/file.txt", b"hello", "text/plain")
    assert (tmp_path / "scope-a" / "file.txt").is_file()

    await storage.delete("scope-a/file.txt")

    assert not (tmp_path / "scope-a" / "file.txt").exists()
    assert not (tmp_path / "scope-a").exists()


@pytest.mark.asyncio
async def test_local_storage_delete_is_noop_on_missing_key(tmp_path: Path):
    storage = LocalObjectStorage(
        base_dir=str(tmp_path),
        public_base_url="http://localhost:8000",
        signing_secret="test-secret",
    )

    await storage.delete("never/existed.txt")


@pytest.mark.asyncio
async def test_local_storage_list_keys_returns_all_under_prefix(tmp_path: Path):
    storage = LocalObjectStorage(
        base_dir=str(tmp_path),
        public_base_url="http://localhost:8000",
        signing_secret="test-secret",
    )
    await storage.upload("scope-a/one.txt", b"1", "text/plain")
    await storage.upload("scope-a/nested/two.txt", b"2", "text/plain")
    await storage.upload("scope-b/three.txt", b"3", "text/plain")

    scope_a = await storage.list_keys(prefix="scope-a")
    scope_b = await storage.list_keys(prefix="scope-b")
    everything = await storage.list_keys()

    assert sorted(scope_a) == ["scope-a/nested/two.txt", "scope-a/one.txt"]
    assert scope_b == ["scope-b/three.txt"]
    assert sorted(everything) == [
        "scope-a/nested/two.txt",
        "scope-a/one.txt",
        "scope-b/three.txt",
    ]


@pytest.mark.asyncio
async def test_local_storage_list_keys_empty_for_unknown_prefix(tmp_path: Path):
    storage = LocalObjectStorage(
        base_dir=str(tmp_path),
        public_base_url="http://localhost:8000",
        signing_secret="test-secret",
    )

    assert await storage.list_keys(prefix="missing") == []


@pytest.mark.asyncio
async def test_s3_storage_delete_calls_client(fake_s3_client: FakeS3Client):
    storage = S3ObjectStorage(bucket="media", region="us-east-1")

    await storage.delete("scope/file.png")

    assert fake_s3_client.delete_calls == [{"Bucket": "media", "Key": "scope/file.png"}]


@pytest.mark.asyncio
async def test_s3_storage_delete_wraps_client_error(fake_s3_client: FakeS3Client):
    fake_s3_client.delete_error = FakeClientError("boom")
    storage = S3ObjectStorage(bucket="media", region="us-east-1")

    with pytest.raises(StorageError):
        await storage.delete("scope/file.png")


@pytest.mark.asyncio
async def test_s3_storage_list_keys_paginates_with_prefix(fake_s3_client: FakeS3Client):
    fake_s3_client.list_pages = [
        [{"Key": "scope/a.png"}, {"Key": "scope/b.png"}],
        [{"Key": "scope/c.png"}],
    ]
    storage = S3ObjectStorage(bucket="media", region="us-east-1")

    keys = await storage.list_keys(prefix="scope")

    assert keys == ["scope/a.png", "scope/b.png", "scope/c.png"]
    assert fake_s3_client.paginate_calls == [
        {"name": "list_objects_v2", "Bucket": "media", "Prefix": "scope/"}
    ]


@pytest.mark.asyncio
async def test_s3_storage_list_keys_wraps_client_error(fake_s3_client: FakeS3Client):
    fake_s3_client.list_error = FakeClientError("boom")
    storage = S3ObjectStorage(bucket="media", region="us-east-1")

    with pytest.raises(StorageError):
        await storage.list_keys(prefix="scope")


@pytest.mark.asyncio
async def test_s3_storage_prefix_goes_before_every_key(tmp_path: Path, fake_s3_client: FakeS3Client):
    source = tmp_path / "report.pdf"
    source.write_bytes(b"%PDF")
    storage = S3ObjectStorage(bucket="media", region="us-east-1", prefix="/avatars/")

    await storage.upload("abc/photo.png", b"png", "image/png")
    await storage.upload_file("abc/report.pdf", source, "application/pdf")
    await storage.generate_presigned_url("abc/photo.png")
    await storage.delete("abc/photo.png")

    sent_keys = [
        fake_s3_client.put_calls[0]["Key"],
        fake_s3_client.upload_fileobj_calls[0]["Key"],
        fake_s3_client.presign_calls[0]["Params"]["Key"],
        fake_s3_client.delete_calls[0]["Key"],
    ]
    assert sent_keys == [
        "avatars/abc/photo.png",
        "avatars/abc/report.pdf",
        "avatars/abc/photo.png",
        "avatars/abc/photo.png",
    ]


@pytest.mark.asyncio
async def test_s3_storage_with_prefix_returns_the_key_it_was_given(fake_s3_client: FakeS3Client):
    storage = S3ObjectStorage(bucket="media", region="us-east-1", prefix="avatars")

    key = await storage.upload("abc/photo.png", b"png", "image/png")

    assert key == "abc/photo.png"


@pytest.mark.asyncio
async def test_s3_storage_list_keys_searches_inside_the_prefix(fake_s3_client: FakeS3Client):
    fake_s3_client.list_pages = [
        [{"Key": "avatars/abc/old.png"}, {"Key": "avatars/abc/new.png"}],
    ]
    storage = S3ObjectStorage(bucket="media", region="us-east-1", prefix="avatars")

    keys = await storage.list_keys(prefix="abc")

    assert keys == ["abc/old.png", "abc/new.png"]
    assert fake_s3_client.paginate_calls == [
        {"name": "list_objects_v2", "Bucket": "media", "Prefix": "avatars/abc/"}
    ]


@pytest.mark.asyncio
async def test_s3_storage_list_keys_without_scope_stays_inside_the_prefix(
    fake_s3_client: FakeS3Client,
):
    storage = S3ObjectStorage(bucket="media", region="us-east-1", prefix="avatars")

    await storage.list_keys()

    assert fake_s3_client.paginate_calls == [
        {"name": "list_objects_v2", "Bucket": "media", "Prefix": "avatars/"}
    ]
