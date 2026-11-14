"""Per-user stored bytes and the plan size / storage limits (integration plan 4.8: file_size_mb, storage_mb).

What counts: every stored VERSION of every file whose status is not DELETED (an infected file whose object was removed
is excluded). `user_storage.bytes_used` is a counter kept in the same transaction as each change to stored content:

  upload complete / new version complete / YouTube transcript stored   +size   (upload_service, version_service, youtube.service)
  delete (all versions removed from storage)                           -sum of the file's versions   (delete_service)
  infected object removed from quarantine                              -sum of the file's versions   (quarantine_service)

`reconcile_user` / `reconcile_all` recompute it from the files + file_versions tables (scripts/reconcile_storage.py).

.zip uploads: this service stores the archive exactly as uploaded and never extracts it (retrieval-service reads it), so
a .zip counts as its own size only.

Pending reservations: the PENDING, unexpired `upload_jobs` rows of the user's files are the in-progress uploads. They are
counted when checking a new initiate and stop counting on complete (job COMPLETED), failure, or expiry. The check and the
job insert happen under a per-user advisory lock held until the request commits, so parallel initiates cannot all pass.

Limits apply only when BILLING_LIMITS_ENABLED. MAX_UPLOAD_SIZE_BYTES stays the hard ceiling (size_limits.py).
"""

from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.billing_messages import BillingDeniedError, PlanLimitError
from app.core.config import settings
from app.core.logging import get_logger
from app.core.metrics import plan_limit_denied_total
from app.core.plan_defaults import MB
from app.services.entitlements_service import get_entitlements_service, limit_of, upgrade_to

logger = get_logger(__name__)

AV_SCAN_INFECTED = "AV_SCAN_INFECTED"


async def add_bytes(db: AsyncSession, user_id: UUID, delta: int) -> None:
    """Adds `delta` (negative to free space) to the user's counter, never below zero. Same transaction as the change."""
    if delta == 0:
        return
    await db.execute(
        text("INSERT INTO user_storage (user_id, bytes_used) VALUES (:u, GREATEST(0, :d)) "
             "ON CONFLICT (user_id) DO UPDATE SET bytes_used = GREATEST(0, user_storage.bytes_used + :d), updated_at = now()"),
        {"u": user_id, "d": delta})


async def bytes_used(db: AsyncSession, user_id: UUID) -> int:
    row = (await db.execute(text("SELECT bytes_used FROM user_storage WHERE user_id = :u"), {"u": user_id})).scalar_one_or_none()
    return int(row or 0)


async def pending_bytes(db: AsyncSession, user_id: UUID) -> int:
    """Declared sizes of the user's in-progress (PENDING, unexpired) uploads."""
    return int((await db.execute(
        text("SELECT COALESCE(SUM(j.expected_size), 0) FROM upload_jobs j JOIN files f ON f.document_id = j.document_id "
             "WHERE f.owner_id = :u AND j.status = 'PENDING' AND j.expires_at > now()"), {"u": user_id})).scalar_one())


async def version_bytes(db: AsyncSession, document_id: UUID) -> int:
    return int((await db.execute(
        text("SELECT COALESCE(SUM(size_bytes), 0) FROM file_versions WHERE document_id = :d"), {"d": document_id})).scalar_one())


async def lock_user(db: AsyncSession, user_id: UUID) -> None:
    """Serialises initiates of one user until the surrounding transaction ends."""
    await db.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"), {"k": f"user_storage:{user_id}"})


def _refuse(limit: str, ent) -> PlanLimitError:
    plan_limit_denied_total.labels(limit=limit).inc()
    return PlanLimitError(limit, upgrade_to(ent))


async def assert_upload_allowed(db: AsyncSession, owner_id: UUID, size_bytes: int) -> None:
    """Called at /files/upload/initiate and new-version initiate, AFTER the content-type and hard-ceiling checks and in the
    same transaction that inserts the upload job. No-op unless BILLING_LIMITS_ENABLED."""
    if not settings.BILLING_LIMITS_ENABLED:
        return
    await assert_not_blocked(db, owner_id)
    ent = await get_entitlements_service().get(owner_id)
    max_file = limit_of(ent, "file_size_mb")
    if max_file >= 0 and size_bytes > max_file * MB:
        raise _refuse("file_size_mb", ent)
    max_storage = limit_of(ent, "storage_mb")
    if max_storage >= 0:
        await lock_user(db, owner_id)
        if await bytes_used(db, owner_id) + await pending_bytes(db, owner_id) + size_bytes > max_storage * MB:
            raise _refuse("storage_mb", ent)


async def assert_complete_allowed(db: AsyncSession, owner_id: UUID, declared_size: int, actual_size: int) -> None:
    """Called at /complete with the object's REAL size (from storage). Raises PlanLimitError when the object is larger than
    declared, larger than the plan's file size, or would push the user over their storage (this upload's own reservation
    is excluded: it is replaced by the actual size). No-op unless BILLING_LIMITS_ENABLED."""
    if not settings.BILLING_LIMITS_ENABLED:
        return
    ent = await get_entitlements_service().get(owner_id)
    max_file = limit_of(ent, "file_size_mb")
    if actual_size > declared_size or (max_file >= 0 and actual_size > max_file * MB):
        raise _refuse("file_size_mb", ent)
    max_storage = limit_of(ent, "storage_mb")
    if max_storage >= 0:
        await lock_user(db, owner_id)
        others_pending = await pending_bytes(db, owner_id) - declared_size
        if await bytes_used(db, owner_id) + max(0, others_pending) + actual_size > max_storage * MB:
            raise _refuse("storage_mb", ent)


async def assert_not_blocked(db: AsyncSession, owner_id: UUID) -> None:
    """Pay-as-you-go users with unpaid storage cannot start uploads (storage.payment_required, cleared by the next
    entitlements.changed)."""
    blocked = (await db.execute(text("SELECT 1 FROM user_upload_blocks WHERE user_id = :u"), {"u": owner_id})).first()
    if blocked is not None:
        plan_limit_denied_total.labels(limit="upload_blocked").inc()
        raise BillingDeniedError("no_credit")


# ---- reconciliation ------------------------------------------------------------------------------------------------

_SUM_SQL = (
    "SELECT COALESCE(SUM(v.size_bytes), 0) FROM file_versions v JOIN files f ON f.document_id = v.document_id "
    "WHERE f.owner_id = :u AND f.status <> 'DELETED' AND NOT (f.status = 'FAILED' AND f.last_error_code = :infected)"
)


async def recomputed_bytes(db: AsyncSession, user_id: UUID) -> int:
    return int((await db.execute(text(_SUM_SQL), {"u": user_id, "infected": AV_SCAN_INFECTED})).scalar_one())


async def reconcile_user(db: AsyncSession, user_id: UUID) -> tuple[int, int]:
    """Recomputes bytes_used from the files table. Returns (counter before, recomputed). Writes only when they differ."""
    before = await bytes_used(db, user_id)
    actual = await recomputed_bytes(db, user_id)
    if before != actual:
        await db.execute(
            text("INSERT INTO user_storage (user_id, bytes_used) VALUES (:u, :b) "
                 "ON CONFLICT (user_id) DO UPDATE SET bytes_used = :b, updated_at = now()"), {"u": user_id, "b": actual})
        logger.warning("storage_counter_corrected", user_id=str(user_id), before=before, after=actual)
    return before, actual


async def reconcile_all(db: AsyncSession) -> dict[str, int]:
    """Every user with a file or a counter row. Returns {"users": n, "corrected": m}."""
    users = (await db.execute(text("SELECT owner_id FROM files UNION SELECT user_id FROM user_storage"))).scalars().all()
    corrected = 0
    for uid in users:
        before, after = await reconcile_user(db, uid)
        corrected += before != after
    return {"users": len(users), "corrected": corrected}


def now() -> datetime:
    return datetime.now(timezone.utc)
