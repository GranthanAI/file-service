"""G6: a deleted user's files stuck UPLOADED / PROCESSING no longer block the purge forever: after purge_after + 7 days they
are aborted and deleted through the normal delete path, each one logged."""

import uuid

import pytest
import structlog
from sqlalchemy import select, text

from app.core.config import settings
from app.core.enums import FileStatus
from app.events import billing_events_consumer as bec
from app.models.file import File
from app.services import storage_service, upload_service
from app.workers.user_purge_worker import purge_due_users
from tests.support.shared_services import migrated_pg_url, minio_bucket, put, session_factory  # noqa: F401  (fixtures)


@pytest.fixture
def env(monkeypatch, minio_bucket):
    client, bucket = minio_bucket
    monkeypatch.setattr(settings, "BUCKET_FILES", bucket)
    monkeypatch.setattr(settings, "AV_SCAN_ENABLED", False)
    monkeypatch.setattr(settings, "BILLING_LIMITS_ENABLED", False)
    return client, bucket


async def stuck_file(sf, client, bucket, owner, status, size=1000):
    async with sf() as db:
        res = await upload_service.initiate_upload(db, client, owner_id=owner, conversation_id=None, filename="a.pdf",
                                                   content_type="application/pdf", size_bytes=size)
        await db.commit()
    async with sf() as db:
        key = (await db.execute(select(File.storage_key).where(File.document_id == res.document_id))).scalar_one()
    put(client, bucket, key, size)
    async with sf() as db:
        await upload_service.complete_upload(db, client, document_id=res.document_id, requester_id=owner)
        await db.execute(text("UPDATE files SET status = :s WHERE document_id = :d"), {"s": status, "d": res.document_id})
        await db.commit()
    return res.document_id, key


async def deleted_user(sf, owner, purge_after_days_ago):
    async with sf() as db:
        await bec.process_message(db, "user.deleted", {"event_id": str(uuid.uuid4()), "user_id": str(owner)})
    async with sf() as db:
        await db.execute(text("UPDATE user_deletions SET purge_after = now() - make_interval(days => :d) WHERE user_id = :u"),
                         {"d": purge_after_days_ago, "u": owner})
        await db.commit()


async def status(sf, doc):
    async with sf() as db:
        return (await db.execute(select(File.status).where(File.document_id == doc))).scalar_one()


async def test_stuck_files_wait_until_the_grace_period_is_over(env, session_factory):
    client, bucket = env
    owner = uuid.uuid4()
    doc, key = await stuck_file(session_factory, client, bucket, owner, "PROCESSING")
    await deleted_user(session_factory, owner, purge_after_days_ago=3)                  # due, but inside the 7-day grace
    assert await purge_due_users(session_factory, client) == 0
    assert await status(session_factory, doc) == FileStatus.PROCESSING and client.stat_object(bucket, key)


@pytest.mark.parametrize("stuck", ["UPLOADED", "SCANNING", "PROCESSING"])
async def test_after_the_grace_period_stuck_files_are_aborted_and_deleted_and_logged(env, session_factory, stuck):
    client, bucket = env
    owner = uuid.uuid4()
    doc, key = await stuck_file(session_factory, client, bucket, owner, stuck)
    ready, ready_key = await stuck_file(session_factory, client, bucket, owner, "READY", size=2000)
    await deleted_user(session_factory, owner, purge_after_days_ago=8)
    with structlog.testing.capture_logs() as logs:
        assert await purge_due_users(session_factory, client) == 1
    assert await status(session_factory, doc) == FileStatus.DELETED and await status(session_factory, ready) == FileStatus.DELETED
    assert not list(client.list_objects(bucket, prefix=key, include_version=True))
    assert not list(client.list_objects(bucket, prefix=ready_key, include_version=True))
    forced = [l for l in logs if l["event"] == "user_purge.stuck_file_forced"]
    assert [(l["document_id"], l["status"]) for l in forced] == [(str(doc), stuck)]    # logged, only for the stuck one
    async with session_factory() as db:
        assert await storage_service.bytes_used(db, owner) == 0                          # counters stay right
        n = (await db.execute(text("SELECT count(*) FROM outbox_events WHERE event_type = 'file.deleted' "
                                   "AND aggregate_id = ANY(:i)"), {"i": [doc, ready]})).scalar_one()
        assert n == 2                                                                    # downstream hears about both


async def test_the_grace_period_does_not_touch_other_users(env, session_factory):
    client, bucket = env
    gone, stays = uuid.uuid4(), uuid.uuid4()
    await stuck_file(session_factory, client, bucket, gone, "PROCESSING")
    keep, _ = await stuck_file(session_factory, client, bucket, stays, "PROCESSING")
    await deleted_user(session_factory, gone, purge_after_days_ago=30)
    await purge_due_users(session_factory, client)
    assert await status(session_factory, keep) == FileStatus.PROCESSING
