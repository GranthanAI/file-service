"""Browser-facing URLs are signed for MINIO_PUBLIC_ENDPOINT; every other storage call keeps the internal client."""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import pytest
from minio import Minio
from minio.credentials import Credentials
from minio.signer import presign_v4

from app.core.config import Settings, settings
from app.services import download_service
from app.storage import minio_client
from app.storage.presign import presign_get, presign_post_policy, presign_put

TTL = timedelta(minutes=5)


@pytest.fixture(autouse=True)
def fresh_public_client(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(minio_client, "_public_client", None)
    monkeypatch.setattr(settings, "MINIO_PUBLIC_ENDPOINT", "files.example.com")
    monkeypatch.setattr(settings, "MINIO_PUBLIC_USE_TLS", True)


def _internal() -> Minio:
    return Minio(endpoint="file-minio:9000", access_key="ak", secret_key="sk", secure=False, region="us-east-1")


def _no_network(*args, **kwargs):
    raise AssertionError("signing must not make a network call")


def test_every_presigned_url_uses_the_public_https_host_without_network() -> None:
    client = minio_client.get_presign_client(_internal())
    with patch.object(client, "_url_open", _no_network):
        put_url = presign_put(client, "bkt", "k/x.pdf", TTL)
        get_url = presign_get(client, "bkt", "k/x.pdf", TTL, response_filename="x.pdf")
        post_url, form = presign_post_policy(client, "bkt", "k/x.pdf", "application/pdf", 10, TTL)
    for url in (put_url, get_url, post_url):
        assert urlsplit(url).scheme == "https"
        assert urlsplit(url).netloc == "files.example.com"
    assert "/us-east-1/s3/aws4_request" in form["x-amz-credential"]


@pytest.mark.parametrize("method", ["GET", "PUT"])
def test_the_signature_is_made_for_the_public_host(method: str) -> None:
    client = minio_client.get_presign_client(_internal())
    make = presign_get if method == "GET" else presign_put
    url = urlsplit(make(client, "bkt", "k/x.pdf", TTL))
    query = {k: v[0] for k, v in parse_qs(url.query).items()}
    signature = query.pop("X-Amz-Signature")
    signed_at = datetime.strptime(query["X-Amz-Date"], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)

    creds = Credentials(settings.MINIO_ACCESS_KEY, settings.MINIO_SECRET_KEY)

    def expected(host: str) -> str:
        unsigned = urlsplit(f"https://{host}{url.path}")
        signed = presign_v4(
            method=method, url=unsigned, region="us-east-1", credentials=creds, date=signed_at, expires=int(TTL.total_seconds())
        )
        return parse_qs(signed.query)["X-Amz-Signature"][0]

    assert signature == expected("files.example.com")
    assert signature != expected("file-minio:9000")


def test_without_a_public_endpoint_the_internal_client_signs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "MINIO_PUBLIC_ENDPOINT", "")
    internal = _internal()
    assert minio_client.get_presign_client(internal) is internal


def test_empty_public_tls_follows_the_internal_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MINIO_PUBLIC_USE_TLS", "")
    assert Settings().MINIO_PUBLIC_USE_TLS is None
    monkeypatch.setattr(settings, "MINIO_PUBLIC_USE_TLS", None)
    monkeypatch.setattr(settings, "MINIO_USE_TLS", False)
    url = presign_get(minio_client.get_presign_client(_internal()), "bkt", "k", TTL)
    assert url.startswith("http://files.example.com/")


async def test_download_links_are_public_and_the_internal_client_is_not_used() -> None:
    internal = MagicMock()
    file = MagicMock(storage_bucket="bkt", storage_key="k/x.pdf", filename="x.pdf")
    with patch.object(download_service.permission_service, "assert_access", AsyncMock(return_value=file)):
        url, _ = await download_service.get_download_url(MagicMock(), internal, uuid4(), uuid4())
    assert url.startswith("https://files.example.com/bkt/k/x.pdf?")
    assert internal.mock_calls == []
