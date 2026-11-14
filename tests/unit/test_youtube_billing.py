"""P7c: the billing reserve and file.youtube.ingested events of YouTube transcript attempts. Real SQL (throwaway database in the
shared Postgres) and real object storage (throwaway bucket); the transcript provider and billing are fakes. No network."""

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select, text

from app.clients.billing_client import BillingUnavailable, ReserveResult
from app.core.billing_messages import BillingDeniedError
from app.core.config import settings
from app.events.outbox_publisher import _build_message
from app.models.file import File
from app.models.outbox import OutboxEvent
from app.models.youtube_source import YoutubeSource
from app.services.youtube_billing import YoutubeBilling
from app.youtube import service as yt
from app.youtube.provider import FetchFailed, NoTranscript, RawSegment, TranscriptTrack
from tests.support.shared_services import migrated_pg_url, minio_bucket, session_factory  # noqa: F401  (fixtures)

URL = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
EN = TranscriptTrack("en", "English", False)


class FakeProvider:
    name = "fake"

    def __init__(self):
        self.errors: list[Exception] = []
        self.calls = 0

    def list_tracks(self, video_id):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return [EN]

    def fetch(self, video_id, track):
        return [RawSegment(0, 2, "Welcome to the show"), RawSegment(2, 3, "Today: gradient descent"), RawSegment(65, 4, "That is all")]

    def video_title(self, video_id):
        return "Gradient Descent Explained"


class FakeClient:
    def __init__(self):
        self.reserves, self.releases = [], []
        self.result = ReserveResult(allowed=True, hold_id="hold-1", granted_group="fast")
        self.fail_with = None
        self.n = 0

    async def check_and_reserve(self, user_id, key, group=None, model="", kind=2):
        self.reserves.append((user_id, key))
        if self.fail_with:
            raise BillingUnavailable(self.fail_with)
        if self.result.allowed:
            self.n += 1
            return ReserveResult(allowed=True, hold_id=f"hold-{self.n}", granted_group="fast")
        return self.result

    async def release(self, user_id, hold_id, reason):
        self.releases.append((user_id, hold_id, reason))
        return True


def deny(reason):
    return ReserveResult(allowed=False, deny_reason=reason, message_key="x")


@pytest.fixture
def env(monkeypatch, minio_bucket):
    client, bucket = minio_bucket
    monkeypatch.setattr(settings, "BUCKET_FILES", bucket)
    monkeypatch.setattr(settings, "BILLING_ENFORCEMENT", "enforce")
    monkeypatch.setattr(settings, "YOUTUBE_BACKOFF_BASE_SECONDS", 0.0)
    monkeypatch.setattr(settings, "YOUTUBE_FETCH_ATTEMPTS", 1)
    fake = FakeClient()
    return client, FakeProvider(), fake, YoutubeBilling(fake)


async def attach(sf, owner, billing, url=URL):
    async with sf() as db:
        result = await yt.attach(db, owner_id=owner, conversation_id=None, url=url, billing=billing)
        await db.commit()
    return result


async def run(sf, minio, provider, doc):
    await yt.run_extraction(sf, minio, provider, doc)


async def source(sf, doc) -> YoutubeSource:
    async with sf() as db:
        return (await db.execute(select(YoutubeSource).where(YoutubeSource.document_id == doc))).scalar_one()


async def ingested(sf, owner) -> list[OutboxEvent]:
    async with sf() as db:
        rows = (await db.execute(select(OutboxEvent).where(OutboxEvent.event_type == "file.youtube.ingested",
                                                           OutboxEvent.aggregate_id == owner).order_by(OutboxEvent.created_at))).scalars()
        return list(rows)


async def make_retry_due(sf, doc):
    async with sf() as db:
        await db.execute(text("UPDATE youtube_sources SET next_retry_at = now() - interval '1 minute' WHERE document_id = :d"), {"d": doc})
        await db.commit()


# ---- reserve outcomes --------------------------------------------------------------------------------------------

async def test_enforce_deny_creates_nothing_and_enqueues_nothing(env, session_factory):
    minio, provider, fake, billing = env
    fake.result = deny("monthly_limit")
    owner = uuid.uuid4()
    with pytest.raises(BillingDeniedError) as e:
        await attach(session_factory, owner, billing)
    assert e.value.status_code == 429 and e.value.detail["reason"] == "monthly_limit" and e.value.detail["message_key"] == "limit.monthly"
    assert e.value.detail["message"] == "You've used this month's allowance. It resets on the 1st, or upgrade."
    async with session_factory() as db:
        assert (await db.execute(select(File).where(File.owner_id == owner))).first() is None
        assert (await db.execute(select(YoutubeSource).where(YoutubeSource.owner_id == owner))).first() is None
    assert await ingested(session_factory, owner) == [] and fake.releases == []


@pytest.mark.parametrize("reason,http,key", [("monthly_limit", 429, "limit.monthly"), ("account_blocked", 403, "account.blocked"),
                                             ("no_credit", 402, "credits.empty")])
async def test_deny_statuses(env, session_factory, reason, http, key):
    minio, provider, fake, billing = env
    fake.result = deny(reason)
    with pytest.raises(BillingDeniedError) as e:
        await attach(session_factory, uuid.uuid4(), billing)
    assert e.value.status_code == http and e.value.detail["message_key"] == key


async def test_billing_down_is_503_in_enforce_only(env, session_factory, monkeypatch):
    minio, provider, fake, billing = env
    fake.fail_with = "breaker_open"
    with pytest.raises(BillingDeniedError) as e:
        await attach(session_factory, uuid.uuid4(), billing)
    assert e.value.status_code == 503 and e.value.detail["message_key"] == "billing.degraded"
    monkeypatch.setattr(settings, "BILLING_ENFORCEMENT", "shadow")
    result = await attach(session_factory, uuid.uuid4(), billing)              # shadow never blocks
    assert result.created and result.source.billing_hold_id is None


async def test_shadow_deny_proceeds_without_a_hold_and_still_reports_usage(env, session_factory, monkeypatch):
    minio, provider, fake, billing = env
    monkeypatch.setattr(settings, "BILLING_ENFORCEMENT", "shadow")
    fake.result = deny("monthly_limit")
    owner = uuid.uuid4()
    result = await attach(session_factory, owner, billing)
    assert result.created and result.source.billing_hold_id is None
    await run(session_factory, minio, FakeProvider(), result.source.document_id)
    events = await ingested(session_factory, owner)
    assert len(events) == 1 and events[0].payload["hold_id"] is None and events[0].payload["status"] == "success"


async def test_off_makes_no_call_and_writes_no_event(env, session_factory, monkeypatch):
    minio, provider, fake, billing = env
    monkeypatch.setattr(settings, "BILLING_ENFORCEMENT", "off")
    owner = uuid.uuid4()
    result = await attach(session_factory, owner, billing)
    await run(session_factory, minio, provider, result.source.document_id)
    assert fake.reserves == [] and await ingested(session_factory, owner) == []
    assert (await source(session_factory, result.source.document_id)).extraction_status == "FETCHED"


async def test_quota_and_url_validation_come_before_the_reserve(env, session_factory, monkeypatch):
    from app.youtube.urls import InvalidYouTubeUrl
    minio, provider, fake, billing = env
    owner = uuid.uuid4()
    with pytest.raises(InvalidYouTubeUrl):
        await attach(session_factory, owner, billing, url="https://example.com/not-youtube")
    await attach(session_factory, owner, billing)                               # one source exists
    fake.reserves.clear()
    monkeypatch.setattr(settings, "YOUTUBE_USER_HOURLY_QUOTA", 1)
    with pytest.raises(yt.QuotaExceeded):
        await attach(session_factory, owner, billing, url="https://www.youtube.com/watch?v=aaaaaaaaaaa")
    assert fake.reserves == []                                                  # the quota refused first: no billing call


async def test_resubmitting_the_same_video_does_not_reserve_again(env, session_factory):
    minio, provider, fake, billing = env
    owner = uuid.uuid4()
    first = await attach(session_factory, owner, billing)
    second = await attach(session_factory, owner, billing)
    assert second.source.document_id == first.source.document_id and not second.created
    assert len(fake.reserves) == 1


# ---- attempts and events -------------------------------------------------------------------------------------------

async def test_one_event_per_attempt_with_the_documented_payload(env, session_factory):
    minio, provider, fake, billing = env
    owner = uuid.uuid4()
    res = await attach(session_factory, owner, billing)
    doc = res.source.document_id
    assert fake.reserves == [(str(owner), f"{doc}:1")]
    await run(session_factory, minio, provider, doc)
    events = await ingested(session_factory, owner)
    assert len(events) == 1
    p = events[0].payload
    assert (p["source_id"], p["document_id"], p["attempt"], p["hold_id"], p["status"], p["user_id"], p["schema_version"]) == (
        f"{doc}:1", str(doc), 1, "hold-1", "success", str(owner), "1.0")
    assert "proxy_bytes" not in p
    wire = _build_message(events[0])                                            # what actually goes on the topic
    import json
    msg = json.loads(wire)
    assert msg["event_type"] == "file.youtube.ingested" and msg["event_id"] == str(events[0].id) and msg["status"] == "success"
    assert events[0].aggregate_id == owner                                      # partition key = user (plan 4.3)


async def test_failure_writes_one_error_event_and_the_retry_is_attempt_2_with_a_new_key(env, session_factory):
    minio, provider, fake, billing = env
    owner = uuid.uuid4()
    res = await attach(session_factory, owner, billing)
    doc = res.source.document_id
    provider.errors = [FetchFailed()]
    await run(session_factory, minio, provider, doc)
    row = await source(session_factory, doc)
    assert row.extraction_status == "FAILED_RETRYABLE"
    events = await ingested(session_factory, owner)
    assert [(e.payload["attempt"], e.payload["status"], e.payload["hold_id"]) for e in events] == [(1, "error", "hold-1")]

    await make_retry_due(session_factory, doc)
    async with session_factory() as db:
        retry = await yt.request_retry(db, owner_id=owner, document_id=doc, billing=billing)
        await db.commit()
    assert retry.start_extraction and retry.reserved_hold == "hold-2"
    assert fake.reserves[-1] == (str(owner), f"{doc}:2")
    row = await source(session_factory, doc)
    assert (row.billing_attempt, row.billing_hold_id) == (2, "hold-2")
    await run(session_factory, minio, provider, doc)
    events = await ingested(session_factory, owner)
    assert [(e.payload["attempt"], e.payload["status"], e.payload["source_id"]) for e in events] == [
        (1, "error", f"{doc}:1"), (2, "success", f"{doc}:2")]
    assert len(fake.reserves) == 2                                              # one reserve per attempt, no more


async def test_retry_denied_changes_nothing(env, session_factory):
    minio, provider, fake, billing = env
    owner = uuid.uuid4()
    res = await attach(session_factory, owner, billing)
    doc = res.source.document_id
    provider.errors = [FetchFailed()]
    await run(session_factory, minio, provider, doc)
    await make_retry_due(session_factory, doc)
    fake.result = deny("monthly_limit")
    with pytest.raises(BillingDeniedError):
        async with session_factory() as db:
            await yt.request_retry(db, owner_id=owner, document_id=doc, billing=billing)
    row = await source(session_factory, doc)
    assert row.billing_attempt == 1 and row.extraction_status == "FAILED_RETRYABLE"
    assert len(await ingested(session_factory, owner)) == 1


async def test_resubmission_of_a_failed_source_is_a_retry_attempt(env, session_factory):
    minio, provider, fake, billing = env
    owner = uuid.uuid4()
    res = await attach(session_factory, owner, billing)
    doc = res.source.document_id
    provider.errors = [FetchFailed()]
    await run(session_factory, minio, provider, doc)
    await make_retry_due(session_factory, doc)
    again = await attach(session_factory, owner, billing)                       # POST /youtube with the same URL
    assert not again.created and again.start_extraction and again.reserved_hold == "hold-2"
    assert fake.reserves[-1][1] == f"{doc}:2"


async def test_worker_restart_reuses_the_attempt_and_emits_exactly_one_event(env, session_factory):
    """A worker dies mid-fetch (lease left behind); another takes over after the lease expired: same attempt, no new reserve,
    one event. A late second finish of the same attempt adds nothing."""
    minio, provider, fake, billing = env
    owner = uuid.uuid4()
    res = await attach(session_factory, owner, billing)
    doc = res.source.document_id
    claimed = await yt._claim(session_factory, doc)                              # worker 1 claims and "crashes"
    assert claimed is not None and claimed.extraction_status == "FETCHING"
    async with session_factory() as db:
        await db.execute(text("UPDATE youtube_sources SET lease_until = now() - interval '1 second' WHERE document_id = :d"), {"d": doc})
        await db.commit()
    await run(session_factory, minio, provider, doc)                              # worker 2 takes over
    assert len(fake.reserves) == 1
    assert len(await ingested(session_factory, owner)) == 1
    await yt._record_failure(session_factory, doc, FetchFailed())                # worker 1 wakes up late and fails
    await yt._record_failure(session_factory, doc, FetchFailed())
    assert len(await ingested(session_factory, owner)) == 1                      # still exactly one for attempt 1
    assert len(fake.reserves) == 1


async def test_permanent_failure_reports_an_error_once(env, session_factory):
    minio, provider, fake, billing = env
    owner = uuid.uuid4()
    res = await attach(session_factory, owner, billing)
    provider.errors = [NoTranscript()]
    await run(session_factory, minio, provider, res.source.document_id)
    events = await ingested(session_factory, owner)
    assert [(e.payload["status"], e.payload["attempt"]) for e in events] == [("error", 1)]
    assert (await source(session_factory, res.source.document_id)).extraction_status == "FAILED_PERMANENT"


async def test_removal_before_the_fetch_finishes_reports_the_attempt_once(env, session_factory):
    minio, provider, fake, billing = env
    owner = uuid.uuid4()
    res = await attach(session_factory, owner, billing)
    doc = res.source.document_id
    async with session_factory() as db:
        assert await yt.remove(db, minio, owner_id=owner, document_id=doc)
        await db.commit()
    await run(session_factory, minio, provider, doc)                              # a worker that still runs finds it removed
    events = await ingested(session_factory, owner)
    assert [(e.payload["status"], e.payload["hold_id"]) for e in events] == [("error", "hold-1")]


async def test_failure_after_the_reserve_releases_the_hold(env, session_factory, monkeypatch):
    minio, provider, fake, billing = env

    def boom(*a, **k):
        raise RuntimeError("database exploded")

    monkeypatch.setattr(yt, "File", boom)           # the row insert fails after the reserve
    with pytest.raises(RuntimeError):
        await attach(session_factory, uuid.uuid4(), billing)
    assert fake.releases == [(fake.reserves[0][0], "hold-1", "cancelled")]


async def test_the_generic_file_retry_never_starts_a_transcript_fetch():
    """POST /files/{id}/retry (retry_service) only re-signals indexing (file.processing_retry); it never calls the YouTube
    service, so it has no billing reserve to make."""
    import inspect
    from app.services import retry_service
    src = inspect.getsource(retry_service)
    assert "youtube" not in src.lower() and "run_extraction" not in src


def test_every_extraction_entry_point_is_known():
    """The only callers that schedule a transcript fetch (router _schedule): attach, retry, GET revival of an expired lease."""
    import inspect
    from app.api.routers import youtube
    src = inspect.getsource(youtube)
    assert src.count("_schedule(tasks,") == 3
