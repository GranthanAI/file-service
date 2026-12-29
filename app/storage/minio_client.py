from minio import Minio

from app.core.config import settings

_client: Minio | None = None


def get_minio_client() -> Minio:
    """Process-scoped reusable MinIO client (see docs/LLD.md §3.1).

    Not a global singleton across processes: each Uvicorn/Gunicorn worker
    process constructs and holds its own instance, which is expected and
    cheap. Within one worker process this same instance is reused across
    requests.
    """
    global _client
    if _client is None:
        _client = Minio(
            endpoint=settings.MINIO_ENDPOINT,
            access_key=settings.MINIO_ACCESS_KEY,
            secret_key=settings.MINIO_SECRET_KEY,
            secure=settings.MINIO_USE_TLS,
        )
    return _client


_public_client: Minio | None = None


def get_presign_client(internal_client: Minio) -> Minio:
    """The client that signs browser-facing URLs. A signature covers the host, so a URL must be signed for the address the
    browser will call: MINIO_PUBLIC_ENDPOINT when set, otherwise `internal_client`. Use it for presigning only; it may not
    be reachable from inside the deployment (the explicit region means signing never tries)."""
    global _public_client
    if not settings.MINIO_PUBLIC_ENDPOINT:
        return internal_client
    if _public_client is None:
        secure = settings.MINIO_PUBLIC_USE_TLS
        _public_client = Minio(
            endpoint=settings.MINIO_PUBLIC_ENDPOINT,
            access_key=settings.MINIO_ACCESS_KEY,
            secret_key=settings.MINIO_SECRET_KEY,
            secure=settings.MINIO_USE_TLS if secure is None else secure,
            region=settings.MINIO_REGION,
        )
    return _public_client
