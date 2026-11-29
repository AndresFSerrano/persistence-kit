import base64
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from httpx import ASGITransport, AsyncClient

import persistence_kit.storage.factory as factory_mod
import persistence_kit.storage.s3 as s3_mod
from persistence_kit.api.exceptions import NotFoundException
from persistence_kit.settings import PersistenceKitSettings
from persistence_kit.storage import (
    CloudFrontUrlSigner,
    MediaStorage,
    StorageConfigError,
    build_media_storage,
    serve_local_media,
)

KEY_PAIR_ID = "K2JCJMDEHXQW5F"
BASE_URL = "https://media.example.org"
CLIP = b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom" + bytes(range(256)) * 4


@pytest.fixture(scope="module")
def private_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture(scope="module")
def pem(private_key) -> str:
    return private_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()


@pytest.fixture(autouse=True)
def reset_media_factory_caches():
    factory_mod._local_media_object_storage_cached.cache_clear()
    factory_mod._s3_media_object_storage_cached.cache_clear()
    yield
    factory_mod._local_media_object_storage_cached.cache_clear()
    factory_mod._s3_media_object_storage_cached.cache_clear()


class PresigningS3Client:
    def __init__(self) -> None:
        self.presign_calls: list[dict] = []
        self.put_calls: list[dict] = []

    def put_object(self, **kwargs) -> None:
        self.put_calls.append(kwargs)

    def generate_presigned_url(self, operation_name: str, *, Params: dict, ExpiresIn: int) -> str:
        self.presign_calls.append({"Params": Params, "ExpiresIn": ExpiresIn})
        return f"https://s3.example.org/{Params['Bucket']}/{Params['Key']}?X-Amz-Signature=abc"


@pytest.fixture
def s3_client(monkeypatch) -> PresigningS3Client:
    client = PresigningS3Client()

    def build_client(service_name: str, region_name: str) -> PresigningS3Client:
        return client

    monkeypatch.setattr(s3_mod, "boto3", SimpleNamespace(client=build_client))
    return client


def _cloudfront_b64decode(value: str) -> bytes:
    return base64.b64decode(value.replace("-", "+").replace("_", "=").replace("~", "/"))


def _canned_policy(resource: str, expires: int) -> bytes:
    return (
        '{"Statement":[{"Resource":"%s","Condition":{"DateLessThan":{"AWS:EpochTime":%d}}}]}'
        % (resource, expires)
    ).encode()


def _parts(url: str) -> tuple[str, dict[str, str]]:
    split = urlsplit(url)
    query = {name: values[0] for name, values in parse_qs(split.query).items()}
    return f"{split.scheme}://{split.netloc}{split.path}", query


def _signer(pem: str, **overrides) -> CloudFrontUrlSigner:
    options = {
        "base_url": BASE_URL,
        "key_pair_id": KEY_PAIR_ID,
        "private_key": pem,
        "path_prefix": "/media",
    }
    options.update(overrides)
    return CloudFrontUrlSigner(**options)


def _settings(**overrides) -> PersistenceKitSettings:
    return PersistenceKitSettings(**{"media_storage_provider": "local", **overrides})


def _s3_settings(pem: str, **overrides) -> PersistenceKitSettings:
    return PersistenceKitSettings(
        **{
            "media_storage_provider": "s3",
            "aws_s3_media_bucket": "my-media",
            "aws_region": "us-east-1",
            "media_cdn_base_url": BASE_URL + "/",
            "media_cdn_path_prefix": "/media/",
            "media_cdn_key_pair_id": KEY_PAIR_ID,
            "media_cdn_private_key": pem,
            **overrides,
        }
    )


def test_the_signed_url_points_at_the_cdn_with_the_canned_policy_params(pem):
    started = int(time.time())

    url = _signer(pem).sign("clips/intro/v1/clip.mp4", expires_in=7200)

    resource, query = _parts(url)
    assert resource == f"{BASE_URL}/media/clips/intro/v1/clip.mp4"
    assert list(query) == ["Expires", "Signature", "Key-Pair-Id"]
    assert query["Key-Pair-Id"] == KEY_PAIR_ID
    assert started + 7200 <= int(query["Expires"]) <= int(time.time()) + 7200


def test_the_signature_verifies_with_the_public_key(pem, private_key):
    url = _signer(pem).sign("clips/intro/v1/clip.mp4", expires_in=60)

    resource, query = _parts(url)
    private_key.public_key().verify(
        _cloudfront_b64decode(query["Signature"]),
        _canned_policy(resource, int(query["Expires"])),
        padding.PKCS1v15(),
        hashes.SHA1(),
    )


def test_a_url_with_another_expiry_does_not_verify(pem, private_key):
    url = _signer(pem).sign("clips/intro/v1/clip.mp4", expires_in=60)

    resource, query = _parts(url)
    with pytest.raises(InvalidSignature):
        private_key.public_key().verify(
            _cloudfront_b64decode(query["Signature"]),
            _canned_policy(resource, int(query["Expires"]) + 3600),
            padding.PKCS1v15(),
            hashes.SHA1(),
        )


def test_the_signature_characters_are_safe_for_a_url(pem):
    _, query = _parts(_signer(pem).sign("clips/a.mp4", expires_in=60))

    assert not set(query["Signature"]) & set("+=/")


def test_without_path_prefix_the_key_hangs_from_the_base(pem):
    url = _signer(pem, path_prefix="", base_url=BASE_URL + "/").sign("a/b.vtt", expires_in=60)

    assert url.startswith(f"{BASE_URL}/a/b.vtt?Expires=")


def test_keys_are_quoted_in_the_url(pem):
    signer = _signer(pem)

    assert signer.url_of("clips/mi clip ñ.mp4") == f"{BASE_URL}/media/clips/mi%20clip%20%C3%B1.mp4"


def test_a_pkcs1_key_with_escaped_newlines_also_signs(private_key):
    pkcs1 = private_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    ).decode()

    url = _signer(pkcs1.replace("\n", "\\n")).sign("clips/a.mp4", expires_in=60)

    resource, query = _parts(url)
    private_key.public_key().verify(
        _cloudfront_b64decode(query["Signature"]),
        _canned_policy(resource, int(query["Expires"])),
        padding.PKCS1v15(),
        hashes.SHA1(),
    )


@pytest.mark.parametrize("missing", ["base_url", "key_pair_id", "private_key"])
def test_the_three_settings_go_together(pem, missing):
    with pytest.raises(StorageConfigError):
        _signer(pem, **{missing: ""})


def test_a_key_that_is_not_pem_is_rejected():
    with pytest.raises(StorageConfigError) as exc:
        _signer("-----BEGIN PRIVATE KEY-----\nnope\n-----END PRIVATE KEY-----")

    assert "MEDIA_CDN_PRIVATE_KEY" in str(exc.value)


def test_a_key_that_is_not_rsa_is_rejected():
    ec_pem = (
        ec.generate_private_key(ec.SECP256R1())
        .private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        .decode()
    )

    with pytest.raises(StorageConfigError) as exc:
        _signer(ec_pem)

    assert str(exc.value) == "MEDIA_CDN_PRIVATE_KEY debe ser una llave RSA."


@pytest.mark.asyncio
async def test_media_on_s3_with_cdn_signs_cloudfront_urls_under_its_namespace(
    pem, s3_client: PresigningS3Client
):
    media = build_media_storage(_s3_settings(pem), namespace="clips", url_prefix="clips")

    url = await media.generate_presigned_url("intro/v1/clip.mp4", expires_in=7200)

    assert url.startswith(f"{BASE_URL}/media/clips/intro/v1/clip.mp4?Expires=")
    assert f"Key-Pair-Id={KEY_PAIR_ID}" in url
    assert s3_client.presign_calls == []


@pytest.mark.asyncio
async def test_media_on_s3_without_cdn_keeps_the_s3_presigned_url(
    pem, s3_client: PresigningS3Client
):
    media = build_media_storage(
        _s3_settings(pem, media_cdn_base_url=None), namespace="clips", url_prefix="clips"
    )

    url = await media.generate_presigned_url("intro/v1/clip.mp4", expires_in=300)

    assert url == "https://s3.example.org/my-media/clips/intro/v1/clip.mp4?X-Amz-Signature=abc"
    assert s3_client.presign_calls == [
        {"Params": {"Bucket": "my-media", "Key": "clips/intro/v1/clip.mp4"}, "ExpiresIn": 300}
    ]


@pytest.mark.asyncio
async def test_media_on_s3_keeps_the_type_the_cdn_will_send(pem, s3_client: PresigningS3Client):
    media = build_media_storage(
        _s3_settings(pem),
        namespace="clips",
        url_prefix="clips",
        allowed_content_types=("video/mp4", "text/vtt"),
        verify_signature=True,
    )
    subtitles = b"WEBVTT\n\n00:00.000 --> 00:01.000\nHola\n"
    media.validate_upload(CLIP, "video/mp4")
    media.validate_upload(subtitles, "text/vtt")

    await media.upload("intro/v1/clip.mp4", CLIP, "video/mp4")
    await media.upload("intro/v1/clip.vtt", subtitles, "text/vtt; charset=utf-8")

    assert [(call["Key"], call["ContentType"]) for call in s3_client.put_calls] == [
        ("clips/intro/v1/clip.mp4", "video/mp4"),
        ("clips/intro/v1/clip.vtt", "text/vtt; charset=utf-8"),
    ]


def test_a_cdn_base_without_its_key_fails_when_building_the_storage(pem, s3_client):
    with pytest.raises(StorageConfigError):
        build_media_storage(
            _s3_settings(pem, media_cdn_private_key=None), namespace="clips", url_prefix="clips"
        )


async def _local_clip(tmp_path: Path, **overrides) -> MediaStorage:
    settings = _settings(
        local_media_storage_dir=str(tmp_path),
        public_base_url="http://localhost:8010/",
        local_media_url_path="/api/v4/media",
        **overrides,
    )
    media = build_media_storage(settings, namespace="clips", url_prefix="clips")
    await media.upload("intro/v1/clip.mp4", CLIP, "video/mp4")
    return media


def _token(url: str) -> str:
    return parse_qs(urlsplit(url).query)["token"][0]


@pytest.mark.asyncio
async def test_local_media_signs_urls_to_its_route(tmp_path: Path):
    media = await _local_clip(tmp_path)

    url = await media.generate_presigned_url("intro/v1/clip.mp4", expires_in=7200)

    assert url.startswith("http://localhost:8010/api/v4/media/clips/intro/v1/clip.mp4?token=")


@pytest.mark.asyncio
async def test_local_media_route_path_defaults_to_media(tmp_path: Path):
    settings = _settings(local_media_storage_dir=str(tmp_path), public_base_url=None)
    media = build_media_storage(settings, namespace="clips", url_prefix="clips")

    url = await media.generate_presigned_url("a.mp4")

    assert url.startswith("/media/clips/a.mp4?token=")


@pytest.mark.asyncio
async def test_local_media_route_path_can_be_the_root(tmp_path: Path):
    settings = _settings(local_media_storage_dir=str(tmp_path), local_media_url_path="/")
    media = build_media_storage(settings, namespace="clips", url_prefix="clips")

    assert (await media.generate_presigned_url("a.mp4")).startswith("/clips/a.mp4?token=")


@pytest.mark.asyncio
async def test_serve_local_media_sends_the_file_with_a_valid_token(tmp_path: Path):
    media = await _local_clip(tmp_path)
    token = _token(await media.generate_presigned_url("intro/v1/clip.mp4"))

    response = await serve_local_media(media, "intro/v1/clip.mp4", token)

    assert isinstance(response, FileResponse)
    assert response.media_type == "video/mp4"


@pytest.mark.asyncio
async def test_serve_local_media_prefers_the_explicit_type(tmp_path: Path):
    media = await _local_clip(tmp_path)
    token = _token(await media.generate_presigned_url("intro/v1/clip.mp4"))

    response = await serve_local_media(
        media, "intro/v1/clip.mp4", token, media_type="application/octet-stream"
    )

    assert response.media_type == "application/octet-stream"


@pytest.mark.asyncio
async def test_serve_local_media_rejects_a_token_of_another_key_or_expired(tmp_path: Path):
    media = await _local_clip(tmp_path)
    await media.upload("intro/v1/other.mp4", CLIP, "video/mp4")
    other = _token(await media.generate_presigned_url("intro/v1/other.mp4"))
    expired = _token(await media.generate_presigned_url("intro/v1/clip.mp4", expires_in=-1))

    for token in (other, expired, "forged.token", None):
        with pytest.raises(HTTPException) as exc:
            await serve_local_media(media, "intro/v1/clip.mp4", token)
        assert exc.value.status_code == 401


@pytest.mark.asyncio
async def test_serve_local_media_raises_not_found_for_a_missing_file(tmp_path: Path):
    media = await _local_clip(tmp_path)
    token = _token(await media.generate_presigned_url("intro/v1/missing.mp4"))

    with pytest.raises(NotFoundException):
        await serve_local_media(media, "intro/v1/missing.mp4", token)


@pytest.mark.asyncio
async def test_serve_local_media_is_not_found_outside_the_disk(pem, s3_client):
    media = build_media_storage(_s3_settings(pem), namespace="clips", url_prefix="clips")

    with pytest.raises(NotFoundException):
        await serve_local_media(media, "intro/v1/clip.mp4", "token")


@pytest.mark.asyncio
async def test_a_local_video_plays_and_seeks_through_an_app(tmp_path: Path):
    media = await _local_clip(tmp_path)
    app = FastAPI()

    @app.get("/api/v4/media/clips/{key:path}")
    async def clip(key: str, token: str | None = None):
        return await serve_local_media(media, key, token)

    path = urlsplit(await media.generate_presigned_url("intro/v1/clip.mp4"))
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        whole = await client.get(f"{path.path}?{path.query}")
        partial = await client.get(f"{path.path}?{path.query}", headers={"Range": "bytes=4-11"})
        refused = await client.get(path.path)

    assert (whole.status_code, whole.content) == (200, CLIP)
    assert (partial.status_code, partial.content) == (206, b"ftypmp42")
    assert refused.status_code == 401
