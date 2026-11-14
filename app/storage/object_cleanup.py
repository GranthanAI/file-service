from minio import Minio
from minio.error import S3Error

from app.core.logging import get_logger

logger = get_logger(__name__)


def delete_object_fully(client: Minio, bucket: str, key: str) -> None:
    """Removes an object and every native S3 version of it (a version-less remove on a versioned bucket only adds a delete
    marker and leaves the bytes behind). Used when an upload is rejected at /complete. A retention-locked version cannot be
    removed; that is logged and the rest is still attempted."""
    for entry in list(client.list_objects(bucket, prefix=key, include_version=True)):
        if entry.object_name != key:
            continue
        try:
            client.remove_object(bucket, key, version_id=entry.version_id)
        except S3Error as e:
            logger.error("object_cleanup_failed", bucket=bucket, key=key, code=e.code)
