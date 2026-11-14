"""Throwaway resources inside the SHARED dev services (no new containers): a database in the shared Postgres (created with a
unique name, migrated with the real Alembic chain, dropped at the end) and a bucket in the shared file-minio. Each fixture
skips cleanly when its service is not reachable."""

import asyncio
import io
import os
import uuid

import pytest
import pytest_asyncio

ADMIN_URL = os.environ.get("TEST_PG_ADMIN_URL", "postgresql://postgres:1234@127.0.0.1:5433/postgres")
MINIO_ENDPOINT = os.environ.get("TEST_MINIO_ENDPOINT", "127.0.0.1:9010")
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


async def _admin(sql: str):
    import asyncpg
    conn = await asyncpg.connect(ADMIN_URL, timeout=3)
    try:
        await conn.execute(sql)
    finally:
        await conn.close()


def alembic_upgrade(url: str, revision: str = "head") -> None:
    from alembic import command
    from alembic.config import Config
    cfg = Config(os.path.join(ROOT, "alembic.ini"))
    cfg.set_main_option("script_location", os.path.join(ROOT, "app", "db", "migrations"))
    cfg.set_main_option("sqlalchemy.url", url)
    command.upgrade(cfg, revision)


@pytest.fixture(scope="session")
def migrated_pg_url():
    name = f"p7_test_{uuid.uuid4().hex[:10]}"
    try:
        asyncio.run(_admin(f'CREATE DATABASE "{name}"'))
    except Exception as e:
        pytest.skip(f"shared Postgres not reachable: {type(e).__name__}")
    url = ADMIN_URL.replace("postgresql://", "postgresql+asyncpg://").rsplit("/", 1)[0] + f"/{name}"
    try:
        alembic_upgrade(url)
        yield url
    finally:
        asyncio.run(_admin(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))


@pytest_asyncio.fixture
async def session_factory(migrated_pg_url):
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    eng = create_async_engine(migrated_pg_url)
    yield async_sessionmaker(bind=eng, expire_on_commit=False, autoflush=False)
    await eng.dispose()


@pytest.fixture(scope="session")
def minio_bucket():
    """(client, bucket): a unique bucket in the shared file-minio, emptied and removed at the end."""
    from minio import Minio
    client = Minio(MINIO_ENDPOINT, access_key="minioadmin", secret_key="minioadmin123", secure=False)
    bucket = f"p7-test-{uuid.uuid4().hex[:10]}"
    try:
        client.make_bucket(bucket)
    except Exception as e:
        pytest.skip(f"shared MinIO not reachable: {type(e).__name__}")
    try:
        yield client, bucket
    finally:
        for obj in client.list_objects(bucket, recursive=True):
            client.remove_object(bucket, obj.object_name)
        client.remove_bucket(bucket)


def put(client, bucket: str, key: str, size: int, content_type: str = "application/pdf") -> None:
    """Stores `size` bytes generated in memory (no files on disk)."""
    client.put_object(bucket, key, io.BytesIO(b"x" * size), size, content_type=content_type)
