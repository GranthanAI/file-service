"""P7e: user.deleted blocks the owner's files at once (404) and the purge removes them after the retention period through the
existing delete path. Real SQL and object storage in throwaway shared resources."""

import uuid
from datetime import datetime, timedelta, timezone

import jwt
import pytest
from fastapi import HTTPException
from fastapi.security import HTTPAuthorizationCredentials
from sqlalchemy import select, text

from app.api.deps import get_current_user_id
from app.core.config import settings
from app.core.enums import FileStatus, PermissionLevel
from app.core.exceptions import FileRecordNotFoundError
from app.events import billing_events_consumer as bec
from app.models.billing_state import UserDeletion
from app.models.file import File
from app.models.outbox import OutboxEvent
from app.repositories.file_permission_repository import FilePermissionRepository
from app.services import permission_service, storage_service, upload_service
from app.workers.user_purge_worker import purge_due_users
from tests.support.shared_services import migrated_pg_url, minio_bucket, put, session_factory  # noqa: F401  (fixtures)


@pytest.fixture
def env(monkeypatch, minio_bucket):
    client, bucket = minio_bucket
    monkeypatch.setattr(settings, "BUCKET_FILES", bucket)
    monkeypatch.setattr(settings, "AV_SCAN_ENABLED", False)
    monkeypatch.setattr(settings, "BILLING_LIMITS_ENABLED", False)
    return client, bucket


async def ready_file(sf, client, bucket, owner, size=1000):
    async with sf() as db:
        res = await upload_service.initiate_upload(db, client, owner_id=owner, conversation_id=None, filename="a.pdf",
                                                   content_type="application/pdf", size_bytes=size)
        await db.commit()
    doc = res.document_id
    async with sf() as db:
        key = (await db.execute(select(File.storage_key).where(File.document_id == doc))).scalar_one()
    put(client, bucket, key, size)
    async with sf() as db:
        await upload_service.complete_upload(db, client, document_id=doc, requester_id=owner)
        await db.execute(text("UPDATE files SET status = 'READY' WHERE document_id = :d"), {"d": doc})
        await db.commit()
    return doc, key


async def user_deleted(sf, owner):
    async with sf() as db:
        await bec.process_message(db, "user.deleted", {"event_id": str(uuid.uuid4()), "user_id": str(owner)})


async def status(sf, doc):
    async with sf() as db:
        return (await db.execute(select(File.status).where(File.document_id == doc))).scalar_one()


def bearer(user):
    token = jwt.encode({"sub": str(user), "exp": datetime.now(timezone.utc) + timedelta(minutes=5)}, settings.JWT_SECRET_KEY,
                       algorithm=settings.JWT_ALGORITHM)
    return HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)


async def test_every_route_is_404_for_a_deleted_owner_but_not_for_others(env, session_factory):
    client, bucket = env
    owner, other = uuid.uuid4(), uuid.uuid4()
    async with session_factory() as db:
        assert await get_current_user_id(bearer(owner), db) == owner               # fine before
    await user_deleted(session_factory, owner)
    async with session_factory() as db:
        with pytest.raises(HTTPException) as e:
            await get_current_user_id(bearer(owner), db)                           # the dependency every user route uses
        assert e.value.status_code == 404
        assert await get_current_user_id(bearer(other), db) == other


async def test_a_deleted_owners_files_are_invisible_to_grantees_and_retrieval(env, session_factory):
    client, bucket = env
    owner, friend = uuid.uuid4(), uuid.uuid4()
    doc, _ = await ready_file(session_factory, client, bucket, owner)
    async with session_factory() as db:
        await FilePermissionRepository.upsert(db, document_id=doc, principal_id=friend, access_level=PermissionLevel.VIEWER, granted_by=owner)
        await db.commit()
    async with session_factory() as db:
        assert (await permission_service.assert_access(db, doc, friend, PermissionLevel.VIEWER)).document_id == doc
        assert await FilePermissionRepository.authorized_document_ids(db, friend, [doc]) == [doc]
    await user_deleted(session_factory, owner)
    async with session_factory() as db:
        with pytest.raises(FileRecordNotFoundError):
            await permission_service.assert_access(db, doc, friend, PermissionLevel.VIEWER)
        with pytest.raises(FileRecordNotFoundError):
            await permission_service.assert_access(db, doc, owner, PermissionLevel.OWNER)
        assert await FilePermissionRepository.authorized_document_ids(db, friend, [doc]) == []
        assert await FilePermissionRepository.authorized_document_ids(db, owner, [doc]) == []


async def test_nothing_is_purged_before_the_retention_period(env, session_factory):
    client, bucket = env
    owner = uuid.uuid4()
    doc, key = await ready_file(session_factory, client, bucket, owner)
    await user_deleted(session_factory, owner)
    assert await purge_due_users(session_factory, client) == 0
    assert await status(session_factory, doc) == FileStatus.READY
    assert client.stat_object(bucket, key)                                         # the object is still there


async def test_purge_after_retention_uses_the_delete_path_counters_and_events(env, session_factory):
    client, bucket = env
    owner = uuid.uuid4()
    a, key_a = await ready_file(session_factory, client, bucket, owner, 1000)
    b, key_b = await ready_file(session_factory, client, bucket, owner, 2500)
    async with session_factory() as db:
        assert await storage_service.bytes_used(db, owner) == 3500
    await user_deleted(session_factory, owner)
    async with session_factory() as db:
        await db.execute(text("UPDATE user_deletions SET purge_after = now() - interval '1 minute' WHERE user_id = :u"), {"u": owner})
        await db.commit()
    assert await purge_due_users(session_factory, client) == 1
    assert await status(session_factory, a) == await status(session_factory, b) == FileStatus.DELETED
    assert not list(client.list_objects(bucket, prefix=key_a, include_version=True))
    assert not list(client.list_objects(bucket, prefix=key_b, include_version=True))
    async with session_factory() as db:
        assert await storage_service.bytes_used(db, owner) == 0
        events = (await db.execute(select(OutboxEvent).where(OutboxEvent.event_type == "file.deleted",
                                                             OutboxEvent.aggregate_id.in_([a, b])))).scalars().all()
        assert len(events) == 2                                                    # downstream (retrieval) is told, once each
        assert (await db.execute(select(UserDeletion.purged_at).where(UserDeletion.user_id == owner))).scalar_one() is not None
    assert await purge_due_users(session_factory, client) == 0                     # replay of the sweep: nothing more happens
    async with session_factory() as db:
        assert len((await db.execute(select(OutboxEvent).where(OutboxEvent.event_type == "file.deleted",
                                                               OutboxEvent.aggregate_id.in_([a, b])))).scalars().all()) == 2


async def test_replayed_user_deleted_does_not_extend_the_retention(env, session_factory):
    owner = uuid.uuid4()
    await user_deleted(session_factory, owner)
    async with session_factory() as db:
        first = (await db.execute(select(UserDeletion).where(UserDeletion.user_id == owner))).scalar_one()
    await user_deleted(session_factory, owner)
    async with session_factory() as db:
        again = (await db.execute(select(UserDeletion).where(UserDeletion.user_id == owner))).scalar_one()
    assert again.purge_after == first.purge_after
    assert (again.purge_after - again.deleted_at).days == settings.USER_FILE_RETENTION_DAYS == 30


async def test_unfinished_files_are_retried_until_they_can_be_deleted(env, session_factory):
    client, bucket = env
    owner = uuid.uuid4()
    pending_doc, _ = await ready_file(session_factory, client, bucket, owner)
    async with session_factory() as db:
        await db.execute(text("UPDATE files SET status = 'PROCESSING' WHERE document_id = :d"), {"d": pending_doc})
        await db.commit()
    async with session_factory() as db:                                            # an upload that never completed
        res = await upload_service.initiate_upload(db, client, owner_id=owner, conversation_id=None, filename="b.pdf",
                                                   content_type="application/pdf", size_bytes=10)
        await db.commit()
    await user_deleted(session_factory, owner)
    async with session_factory() as db:
        await db.execute(text("UPDATE user_deletions SET purge_after = now() - interval '1 minute' WHERE user_id = :u"), {"u": owner})
        await db.commit()
    assert await purge_due_users(session_factory, client) == 0                      # PROCESSING cannot be deleted yet
    assert await status(session_factory, res.document_id) == FileStatus.DELETED     # the never-uploaded one is gone
    assert await status(session_factory, pending_doc) == FileStatus.PROCESSING
    async with session_factory() as db:
        await db.execute(text("UPDATE files SET status = 'READY' WHERE document_id = :d"), {"d": pending_doc})
        await db.commit()
    assert await purge_due_users(session_factory, client) == 1
    assert await status(session_factory, pending_doc) == FileStatus.DELETED


async def test_other_users_are_untouched(env, session_factory):
    client, bucket = env
    gone, stays = uuid.uuid4(), uuid.uuid4()
    await ready_file(session_factory, client, bucket, gone)
    keep, _ = await ready_file(session_factory, client, bucket, stays)
    await user_deleted(session_factory, gone)
    async with session_factory() as db:
        await db.execute(text("UPDATE user_deletions SET purge_after = now() - interval '1 minute'"))
        await db.commit()
    await purge_due_users(session_factory, client)
    assert await status(session_factory, keep) == FileStatus.READY
    async with session_factory() as db:
        assert await storage_service.bytes_used(db, stays) == 1000
