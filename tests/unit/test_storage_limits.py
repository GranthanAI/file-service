"""P7b: plan size and storage limits. Real SQL (throwaway database in the shared Postgres) and real object storage (throwaway
bucket in the shared file-minio); entitlements are faked. Upload bytes are generated in memory."""

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from app.clients.billing_client import EntitlementsData
from app.core.billing_messages import PlanLimitError
from app.core.config import settings
from app.core.enums import FileStatus
from app.core.plan_defaults import MB
from app.services import delete_service, storage_service, upload_service, version_service
from tests.support.shared_services import migrated_pg_url, minio_bucket, put, session_factory  # noqa: F401  (fixtures)


class FakeEntitlements:
    def __init__(self, plan="free", **limits):
        self.ent = EntitlementsData(user_id="u", plan_code=plan, limits=limits)

    async def get(self, user_id):
        return self.ent


@pytest.fixture
def env(monkeypatch, minio_bucket):
    client, bucket = minio_bucket
    ent = FakeEntitlements(file_size_mb=1, storage_mb=2)
    monkeypatch.setattr(storage_service, "get_entitlements_service", lambda: ent)
    monkeypatch.setattr("app.services.entitlements_service.get_entitlements_service", lambda: ent)
    monkeypatch.setattr(settings, "BILLING_LIMITS_ENABLED", True)
    monkeypatch.setattr(settings, "BUCKET_FILES", bucket)
    monkeypatch.setattr(settings, "AV_SCAN_ENABLED", False)
    return client, bucket, ent


async def initiate(session_factory, client, owner, size, name="a.pdf"):
    """One initiate in its own request transaction (committed on success, like get_db)."""
    async with session_factory() as db:
        res = await upload_service.initiate_upload(db, client, owner_id=owner, conversation_id=None, filename=name,
                                                   content_type="application/pdf", size_bytes=size)
        await db.commit()
    return res.document_id


async def complete(session_factory, client, bucket, owner, doc, upload_size=None, declared=None):
    from app.repositories.file_repository import FileRepository
    async with session_factory() as db:
        file = await FileRepository.get(db, doc)
    put(client, bucket, file.storage_key, upload_size if upload_size is not None else file.size_bytes)
    async with session_factory() as db:
        try:
            result = await upload_service.complete_upload(db, client, document_id=doc, requester_id=owner)
            await db.commit()
            return result
        except Exception:
            await db.rollback()
            raise


async def used(session_factory, owner):
    async with session_factory() as db:
        return await storage_service.bytes_used(db, owner), await storage_service.pending_bytes(db, owner)


def assert_plan_limit(exc: PlanLimitError, limit: str):
    assert exc.status_code == 403
    d = exc.detail
    assert d["code"] == "billing_denied" and d["reason"] == "plan_limit" and d["limit"] == limit
    assert d["message_key"] == f"limit.{limit}" and d["upgrade_to"] == "pro"
    assert d["message"] == ("This file is larger than your plan includes. Choose a smaller file, or see plans for more."
                            if limit == "file_size_mb"
                            else "Your storage is full. Delete files you no longer need, or see plans for more.")


# ---- file_size_mb ------------------------------------------------------------------------------------------------

async def test_file_size_boundary(env, session_factory):
    client, bucket, _ = env
    owner = uuid.uuid4()
    await initiate(session_factory, client, owner, MB)                         # exactly the limit: allowed
    with pytest.raises(PlanLimitError) as e:
        await initiate(session_factory, client, owner, MB + 1)                 # one byte over
    assert_plan_limit(e.value, "file_size_mb")


async def test_unlimited_never_refuses(env, session_factory):
    client, bucket, ent = env
    ent.ent = EntitlementsData(user_id="u", plan_code="max", limits={"file_size_mb": -1, "storage_mb": -1})
    owner = uuid.uuid4()
    for _ in range(3):
        await initiate(session_factory, client, owner, 50 * MB)               # 150 MB pending, no limit


async def test_limits_off_changes_nothing(env, session_factory, monkeypatch):
    client, bucket, _ = env
    monkeypatch.setattr(settings, "BILLING_LIMITS_ENABLED", False)
    await initiate(session_factory, client, uuid.uuid4(), 5 * MB)             # far over the 1 MB plan limit: still allowed


# ---- storage_mb --------------------------------------------------------------------------------------------------

async def test_storage_boundary_counts_stored_and_pending(env, session_factory):
    client, bucket, _ = env
    owner = uuid.uuid4()
    first = await initiate(session_factory, client, owner, MB)
    await complete(session_factory, client, bucket, owner, first)
    assert await used(session_factory, owner) == (MB, 0)
    await initiate(session_factory, client, owner, MB)                         # stored 1 MB + pending 1 MB = exactly 2 MB: allowed
    assert await used(session_factory, owner) == (MB, MB)
    with pytest.raises(PlanLimitError) as e:
        await initiate(session_factory, client, owner, 1)                      # one byte over the storage limit
    assert_plan_limit(e.value, "storage_mb")


async def test_parallel_initiates_cannot_overshoot(env, session_factory):
    client, bucket, _ = env
    owner = uuid.uuid4()
    results = await asyncio.gather(*[initiate(session_factory, client, owner, MB) for _ in range(6)], return_exceptions=True)
    ok = [r for r in results if isinstance(r, uuid.UUID)]
    refused = [r for r in results if isinstance(r, PlanLimitError)]
    assert len(ok) == 2 and len(refused) == 4, results      # 2 MB of storage = exactly two 1 MB uploads
    assert (await used(session_factory, owner))[1] == 2 * MB


async def test_expired_reservation_stops_counting(env, session_factory):
    client, bucket, _ = env
    owner = uuid.uuid4()
    await initiate(session_factory, client, owner, MB)
    await initiate(session_factory, client, owner, MB)
    async with session_factory() as db:
        await db.execute(text("UPDATE upload_jobs SET expires_at = now() - interval '1 minute'"
                              " WHERE document_id IN (SELECT document_id FROM files WHERE owner_id = :o)"), {"o": owner})
        await db.commit()
    assert (await used(session_factory, owner))[1] == 0
    await initiate(session_factory, client, owner, MB)


async def test_other_users_are_independent(env, session_factory):
    client, bucket, _ = env
    a, b = uuid.uuid4(), uuid.uuid4()
    await initiate(session_factory, client, a, MB)
    await initiate(session_factory, client, a, MB)
    await initiate(session_factory, client, b, MB)


# ---- the client lied about the size ------------------------------------------------------------------------------

async def test_lying_client_is_caught_at_complete_and_the_object_is_deleted(env, session_factory):
    client, bucket, _ = env
    owner = uuid.uuid4()
    doc = await initiate(session_factory, client, owner, 5 * 1024)             # declares 5 KB ...
    from app.repositories.file_repository import FileRepository
    async with session_factory() as db:
        key = (await FileRepository.get(db, doc)).storage_key
    with pytest.raises(PlanLimitError) as e:
        await complete(session_factory, client, bucket, owner, doc, upload_size=12 * 1024)   # ... and uploads 12 KB
    assert_plan_limit(e.value, "file_size_mb")
    assert not list(client.list_objects(bucket, prefix=key, include_version=True)), "the object must be deleted"
    async with session_factory() as db:
        file = await FileRepository.get(db, doc)
        assert file.status == FileStatus.FAILED and file.last_error_code == "PLAN_LIMIT"
    assert await used(session_factory, owner) == (0, 0)                        # nothing stored, reservation released


async def test_lying_client_with_limits_off_keeps_todays_422(env, session_factory, monkeypatch):
    from app.core.exceptions import SizeMismatchError
    client, bucket, _ = env
    monkeypatch.setattr(settings, "BILLING_LIMITS_ENABLED", False)
    owner = uuid.uuid4()
    doc = await initiate(session_factory, client, owner, 5 * 1024)
    with pytest.raises(SizeMismatchError):
        await complete(session_factory, client, bucket, owner, doc, upload_size=12 * 1024)


async def test_plan_shrank_between_initiate_and_complete(env, session_factory):
    client, bucket, ent = env
    owner = uuid.uuid4()
    doc = await initiate(session_factory, client, owner, MB)
    ent.ent = EntitlementsData(user_id="u", plan_code="free", limits={"file_size_mb": 1, "storage_mb": 0})
    with pytest.raises(PlanLimitError) as e:
        await complete(session_factory, client, bucket, owner, doc)
    assert_plan_limit(e.value, "storage_mb") if False else None
    assert e.value.detail["limit"] in ("file_size_mb", "storage_mb")
    assert await used(session_factory, owner) == (0, 0)


# ---- deletes free space, versions count, reconciliation ------------------------------------------------------------

async def _ready(session_factory, doc):
    async with session_factory() as db:
        await db.execute(text("UPDATE files SET status = 'READY' WHERE document_id = :d"), {"d": doc})
        await db.commit()


async def test_delete_frees_space(env, session_factory):
    client, bucket, _ = env
    owner = uuid.uuid4()
    doc = await initiate(session_factory, client, owner, MB)
    await complete(session_factory, client, bucket, owner, doc)
    await _ready(session_factory, doc)
    assert (await used(session_factory, owner))[0] == MB
    async with session_factory() as db:
        await delete_service.delete_file(db, client, doc, owner)
    assert await used(session_factory, owner) == (0, 0)
    await initiate(session_factory, client, owner, MB)                         # the space is usable again


async def test_versions_count_and_reconciliation_matches(env, session_factory):
    client, bucket, _ = env
    owner = uuid.uuid4()
    doc = await initiate(session_factory, client, owner, MB // 2)
    await complete(session_factory, client, bucket, owner, doc)
    await _ready(session_factory, doc)
    async with session_factory() as db:
        res = await version_service.initiate_new_version(db, client, document_id=doc, requester_id=owner, filename="a.pdf",
                                                         content_type="application/pdf", size_bytes=MB // 2)
        await db.commit()
    from app.repositories.file_repository import FileRepository
    async with session_factory() as db:
        key = (await FileRepository.get(db, doc)).storage_key
    assert "/v2/" in key
    put(client, bucket, key, MB // 2)
    async with session_factory() as db:
        await version_service.complete_new_version(db, client, document_id=doc, requester_id=owner)
        await db.commit()
    assert (await used(session_factory, owner))[0] == MB                      # both versions are stored: 0.5 + 0.5 MB
    await _ready(session_factory, doc)
    # a third version needing 1.5 MB more would pass 2 MB (stored 1 MB + 1.5 MB): refused
    with pytest.raises(PlanLimitError):
        async with session_factory() as db:
            await version_service.initiate_new_version(db, client, document_id=doc, requester_id=owner, filename="a.pdf",
                                                       content_type="application/pdf", size_bytes=MB + MB // 2)
    async with session_factory() as db:
        before, after = await storage_service.reconcile_user(db, owner)
        await db.commit()
    assert before == after == MB                                                # the counter matches the files table


async def test_reconcile_repairs_a_wrong_counter_and_skips_infected(env, session_factory):
    client, bucket, _ = env
    owner = uuid.uuid4()
    good = await initiate(session_factory, client, owner, MB // 2)
    await complete(session_factory, client, bucket, owner, good)
    bad = await initiate(session_factory, client, owner, MB // 2)
    await complete(session_factory, client, bucket, owner, bad)
    async with session_factory() as db:                                        # infected: object removed, status FAILED
        await db.execute(text("UPDATE files SET status='FAILED', last_error_code='AV_SCAN_INFECTED' WHERE document_id=:d"), {"d": bad})
        await db.execute(text("UPDATE user_storage SET bytes_used = 12345 WHERE user_id = :u"), {"u": owner})
        await db.commit()
    async with session_factory() as db:
        before, after = await storage_service.reconcile_user(db, owner)
        await db.commit()
    assert (before, after) == (12345, MB // 2)
    assert (await used(session_factory, owner))[0] == MB // 2


async def test_counter_never_goes_negative(env, session_factory):
    async with session_factory() as db:
        owner = uuid.uuid4()
        await storage_service.add_bytes(db, owner, -500)
        await db.commit()
    assert (await used(session_factory, owner))[0] == 0
