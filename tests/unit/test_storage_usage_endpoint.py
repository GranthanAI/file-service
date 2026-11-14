"""P7d: GET /internal/storage/usage (service token required, correct bytes) and the Pay-as-you-go upload block."""

import uuid

import pytest
import pytest_asyncio
import httpx
from sqlalchemy import text

from app.api.deps import get_db
from app.clients.billing_client import EntitlementsData
from app.core.billing_messages import BillingDeniedError
from app.core.config import settings
from app.events import billing_events_consumer as bec
from app.main import app
from app.services import storage_service
from tests.support.shared_services import migrated_pg_url, session_factory  # noqa: F401  (fixtures)


@pytest_asyncio.fixture
async def client(session_factory, monkeypatch):
    monkeypatch.setattr(settings, "INTERNAL_SERVICE_TOKENS", "billing-token, other-token")

    async def _db():
        async with session_factory() as s:
            yield s
            await s.commit()

    app.dependency_overrides[get_db] = _db
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        yield c
    app.dependency_overrides.pop(get_db, None)


async def test_token_required(client):
    uid = uuid.uuid4()
    assert (await client.get(f"/internal/storage/usage?user_id={uid}")).status_code == 401
    assert (await client.get(f"/internal/storage/usage?user_id={uid}", headers={"Authorization": "Bearer wrong"})).status_code == 401
    assert (await client.get(f"/internal/storage/usage?user_id={uid}", headers={"Authorization": "Basic billing-token"})).status_code == 401


async def test_correct_bytes_and_shape(client, session_factory):
    uid = uuid.uuid4()
    async with session_factory() as db:
        await storage_service.add_bytes(db, uid, 3 * 1024 * 1024 + 7)
        await db.commit()
    r = await client.get(f"/internal/storage/usage?user_id={uid}", headers={"Authorization": "Bearer billing-token"})
    assert r.status_code == 200
    body = r.json()
    assert body["user_id"] == str(uid) and body["bytes_used"] == 3 * 1024 * 1024 + 7 and body["measured_at"]
    empty = await client.get(f"/internal/storage/usage?user_id={uuid.uuid4()}", headers={"Authorization": "Bearer other-token"})
    assert empty.json()["bytes_used"] == 0
    assert (await client.get("/internal/storage/usage?user_id=nope", headers={"Authorization": "Bearer billing-token"})).status_code == 422


async def test_upload_block_and_unblock(session_factory, monkeypatch):
    uid = uuid.uuid4()
    ent = type("E", (), {"get": staticmethod(lambda u: _ent())})
    async def _ent():
        return EntitlementsData(user_id="u", plan_code="payg", limits={"file_size_mb": 100, "storage_mb": -1})
    monkeypatch.setattr(storage_service, "get_entitlements_service", lambda: ent)
    monkeypatch.setattr(settings, "BILLING_LIMITS_ENABLED", True)

    async with session_factory() as db:
        await storage_service.assert_upload_allowed(db, uid, 1024)                       # not blocked yet
        await bec.process_message(db, "storage.payment_required", {"event_id": str(uuid.uuid4()), "user_id": str(uid)})
    async with session_factory() as db:
        with pytest.raises(BillingDeniedError) as e:
            await storage_service.assert_upload_allowed(db, uid, 1024)
    assert e.value.status_code == 402
    assert e.value.detail["code"] == "billing_denied" and e.value.detail["reason"] == "no_credit"
    assert e.value.detail["message_key"] == "credits.empty"
    async with session_factory() as db:                                                  # another user is unaffected
        await storage_service.assert_upload_allowed(db, uuid.uuid4(), 1024)
        await bec.process_message(db, "entitlements.changed", {"event_id": str(uuid.uuid4()), "user_id": str(uid)})
    async with session_factory() as db:
        await storage_service.assert_upload_allowed(db, uid, 1024)                       # unblocked by the next entitlements.changed


async def test_block_is_ignored_when_limits_are_off(session_factory, monkeypatch):
    uid = uuid.uuid4()
    monkeypatch.setattr(settings, "BILLING_LIMITS_ENABLED", False)
    async with session_factory() as db:
        await bec.process_message(db, "storage.payment_required", {"event_id": str(uuid.uuid4()), "user_id": str(uid)})
    async with session_factory() as db:
        await storage_service.assert_upload_allowed(db, uid, 1024)
