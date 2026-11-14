"""file-service entitlements (in-process cache), the bundled Free limits, codec startup check, and the billing-events
consumers (deduped; throwaway database in the shared Postgres)."""

import asyncio
import uuid
from pathlib import Path

import pytest
import yaml

from tests.support.shared_services import migrated_pg_url, session_factory  # noqa: F401  (fixtures)
from app.clients.billing_client import BillingUnavailable, EntitlementsData
from app.core.plan_defaults import FREE_LIMITS, next_plan
from app.events import billing_events_consumer as bec
from app.events.codecs import check_kafka_codecs, missing_codecs
from app.services.entitlements_service import EntitlementsService, free_entitlements, get_entitlements_service, limit_of, upgrade_to


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


class FakeBilling:
    def __init__(self, plan="pro", limits=None):
        self.calls, self.down = 0, False
        self.ent = EntitlementsData(user_id="u", plan_code=plan, limits=limits or {"file_size_mb": 50}, source="subscription")

    async def get_entitlements(self, user_id):
        self.calls += 1
        if self.down:
            raise BillingUnavailable("unavailable")
        return self.ent


async def test_miss_then_hit_calls_billing_once():
    billing, clock = FakeBilling(), Clock()
    svc = EntitlementsService(billing, clock)
    assert (await svc.get("u1")).plan_code == "pro"
    await svc.get("u1")
    assert billing.calls == 1


async def test_fresh_copy_expires_after_60_seconds():
    billing, clock = FakeBilling(), Clock()
    svc = EntitlementsService(billing, clock)
    await svc.get("u1")
    clock.t += 61
    await svc.get("u1")
    assert billing.calls == 2


async def test_billing_down_uses_stale_up_to_one_hour_then_free():
    billing, clock = FakeBilling(plan="max"), Clock()
    svc = EntitlementsService(billing, clock)
    await svc.get("u1")
    billing.down = True
    clock.t += 120                                   # fresh expired, stale still valid
    ent = await svc.get("u1")
    assert ent.plan_code == "max" and ent.source == "stale"
    clock.t += 3600                                  # stale expired too
    ent = await svc.get("u1")
    assert ent.plan_code == "free" and ent.source == "free_fallback" and ent.limits == FREE_LIMITS


async def test_nothing_cached_and_billing_down_is_free():
    billing = FakeBilling()
    billing.down = True
    assert (await EntitlementsService(billing, Clock()).get("u1")).limits == FREE_LIMITS


async def test_invalidate_drops_fresh_and_stale():
    billing, clock = FakeBilling(), Clock()
    svc = EntitlementsService(billing, clock)
    await svc.get("u1")
    svc.invalidate("u1")
    billing.down = True
    assert (await svc.get("u1")).source == "free_fallback"      # not even a stale copy is left


def test_unlimited_and_missing_limits():
    ent = EntitlementsData(user_id="u", plan_code="max", limits={"storage_mb": -1})
    assert limit_of(ent, "storage_mb") == -1
    assert limit_of(ent, "file_size_mb") == FREE_LIMITS["file_size_mb"]


def test_upgrade_target():
    assert next_plan("free") == "pro" and next_plan("pro") == "max" and next_plan("max") is None and next_plan("payg") is None
    assert upgrade_to(free_entitlements("u")) == "pro"


PLANS_YAML = Path(__file__).resolve().parents[3] / "billing-service" / "config" / "plans.yaml"


@pytest.mark.skipif(not PLANS_YAML.exists(), reason="billing-service repo not next to this one")
def test_bundled_free_limits_match_plans_yaml():
    plans = yaml.safe_load(PLANS_YAML.read_text(encoding="utf-8"))
    free = next(p for p in plans["plans"] if p["code"] == "free")
    assert dict(free["limits"]) == FREE_LIMITS


# ---- codecs --------------------------------------------------------------------------------------------------------

def test_codecs_present_in_this_environment():
    assert missing_codecs() == []
    check_kafka_codecs()


def test_missing_codec_fails_startup(monkeypatch):
    import aiokafka.codec as codec
    monkeypatch.setattr(codec, "has_zstd", lambda: False)
    monkeypatch.setattr(codec, "has_lz4", lambda: False)
    assert missing_codecs() == ["lz4", "zstd"]
    with pytest.raises(RuntimeError, match="lz4, zstd"):
        check_kafka_codecs()


def test_every_codec_roundtrips_through_cramjam():
    import aiokafka.codec as codec
    data = b"x" * 1000
    for enc, dec in ((codec.snappy_encode, codec.snappy_decode), (codec.lz4_encode, codec.lz4_decode),
                     (codec.zstd_encode, codec.zstd_decode), (codec.gzip_encode, codec.gzip_decode)):
        assert dec(enc(data)) == data


# ---- consumers -----------------------------------------------------------------------------------------------------

def test_cache_invalidation_for_both_topics():
    svc = get_entitlements_service()
    for topic in ("entitlements.changed", "user.deleted"):
        uid = uuid.uuid4()
        svc._fresh[str(uid)] = (10**12, EntitlementsData(user_id=str(uid), plan_code="pro"))
        svc._stale[str(uid)] = (10**12, EntitlementsData(user_id=str(uid), plan_code="pro"))
        bec.invalidate_cache_for(topic, {"user_id": str(uid)})
        assert str(uid) not in svc._fresh and str(uid) not in svc._stale
    bec.invalidate_cache_for("entitlements.changed", {"user_id": "not-a-uuid"})     # ignored, no exception
    bec.invalidate_cache_for("storage.payment_required", {"user_id": str(uuid.uuid4())})


async def test_consumer_events_are_deduped_and_idempotent(session_factory):
    from sqlalchemy import select
    from app.models.billing_state import UserDeletion, UserUploadBlock
    uid = uuid.uuid4()
    deleted = {"event_id": str(uuid.uuid4()), "user_id": str(uid)}
    async with session_factory() as db:
        await bec.process_message(db, "storage.payment_required", {"event_id": str(uuid.uuid4()), "user_id": str(uid)})
    async with session_factory() as db:
        assert (await db.execute(select(UserUploadBlock).where(UserUploadBlock.user_id == uid))).scalar_one_or_none() is not None
        await bec.process_message(db, "entitlements.changed", {"event_id": str(uuid.uuid4()), "user_id": str(uid)})
    async with session_factory() as db:
        assert (await db.execute(select(UserUploadBlock).where(UserUploadBlock.user_id == uid))).scalar_one_or_none() is None
        await bec.process_message(db, "user.deleted", deleted)
    async with session_factory() as db:
        first = (await db.execute(select(UserDeletion).where(UserDeletion.user_id == uid))).scalar_one()
        await bec.process_message(db, "user.deleted", deleted)                           # same event again
        await bec.process_message(db, "user.deleted", {**deleted, "event_id": str(uuid.uuid4())})   # a NEW event, same user
    async with session_factory() as db:
        again = (await db.execute(select(UserDeletion).where(UserDeletion.user_id == uid))).scalar_one()
        assert again.deleted_at == first.deleted_at and again.purge_after == first.purge_after   # first deletion time kept
        assert (again.purge_after - again.deleted_at).days == 30


async def test_consumer_ignores_events_without_ids(session_factory):
    async with session_factory() as db:
        await bec.process_message(db, "user.deleted", {"user_id": str(uuid.uuid4())})
        await bec.process_message(db, "user.deleted", {"event_id": str(uuid.uuid4())})
