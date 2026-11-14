"""user.deleted, second half: after USER_FILE_RETENTION_DAYS the deleted user's files and objects are removed through the
EXISTING delete path (delete_service.delete_file), so storage counters and file.deleted events stay correct. Idempotent: a
user is marked purged only when no file of theirs is left; anything not yet deletable (still UPLOADED / PROCESSING) is retried
on the next sweep."""

import asyncio
from datetime import datetime, timedelta, timezone

from minio import Minio
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.enums import FileStatus
from app.core.logging import get_logger
from app.models.billing_state import UserDeletion
from app.models.file import File
from app.models.youtube_source import YoutubeSource
from app.repositories.file_repository import FileRepository
from app.services import delete_service

logger = get_logger(__name__)


async def purge_user(factory: async_sessionmaker[AsyncSession], minio: Minio, user_id, *, force_stuck: bool = False) -> bool:
    """Returns True when nothing of the user's is left. `force_stuck`: abort and delete files still mid-processing."""
    from app.youtube.service import emit_ingested

    async with factory() as db:                                    # YouTube sources: close unfinished billing attempts
        for source in (await db.execute(select(YoutubeSource).where(
                YoutubeSource.owner_id == user_id, YoutubeSource.removed_at.is_(None)).with_for_update())).scalars():
            source.removed_at = datetime.now(timezone.utc)
            db.add(source)
            await emit_ingested(db, source, "error")
        await db.commit()

    async with factory() as db:
        ids = list((await db.execute(select(File.document_id).where(File.owner_id == user_id, File.status != FileStatus.DELETED))).scalars())
    remaining = 0
    for document_id in ids:
        try:
            async with factory() as db:
                file = await FileRepository.get(db, document_id)
                if file is None or file.status == FileStatus.DELETED:
                    continue
                if file.status == FileStatus.UPLOADING:             # no object exists yet
                    await FileRepository.update_status(db, file, FileStatus.FAILED, last_error_code="USER_DELETED")
                    await db.commit()
                if file.status in (FileStatus.UPLOADED, FileStatus.SCANNING, FileStatus.PROCESSING):
                    if not force_stuck:
                        remaining += 1                               # mid-indexing: the lifecycle forbids deleting now
                        continue
                    # Past purge_after + the grace period: abort the processing (-> FAILED) and delete through the normal path.
                    logger.warning("user_purge.stuck_file_forced", user_id=str(user_id), document_id=str(document_id),
                                   status=file.status.value)
                    await FileRepository.update_status(db, file, FileStatus.FAILED, last_error_code="USER_DELETED_FORCED")
                    await db.commit()
                await delete_service.delete_file(db, minio, document_id, user_id, _purge=True)
        except Exception:  # noqa: BLE001 - one file must not stop the rest
            remaining += 1
            logger.exception("user_purge.file_failed", document_id=str(document_id))
    if remaining == 0:
        async with factory() as db:
            await db.execute(text("DELETE FROM user_storage WHERE user_id = :u"), {"u": user_id})
            await db.execute(text("DELETE FROM user_upload_blocks WHERE user_id = :u"), {"u": user_id})
            await db.commit()
    return remaining == 0


async def purge_due_users(factory: async_sessionmaker[AsyncSession], minio: Minio, now: datetime | None = None) -> int:
    """One sweep. Returns how many users were fully purged."""
    now = now or datetime.now(timezone.utc)
    async with factory() as db:
        due = list((await db.execute(select(UserDeletion.user_id, UserDeletion.purge_after).where(
            UserDeletion.purge_after <= now, UserDeletion.purged_at.is_(None)))).all())
    done = 0
    grace = timedelta(days=settings.USER_PURGE_STUCK_GRACE_DAYS)
    for user_id, purge_after in due:
        if await purge_user(factory, minio, user_id, force_stuck=now >= purge_after + grace):
            async with factory() as db:
                await db.execute(text("UPDATE user_deletions SET purged_at = now() WHERE user_id = :u"), {"u": user_id})
                await db.commit()
            logger.info("user_purged", user_id=str(user_id))
            done += 1
    return done


async def run_user_purge_worker(factory: async_sessionmaker[AsyncSession], minio: Minio, stop_event: asyncio.Event) -> None:
    logger.info("user_purge_worker.started")
    while not stop_event.is_set():
        try:
            await purge_due_users(factory, minio)
        except Exception:  # noqa: BLE001
            logger.exception("user_purge_worker.sweep_failed")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=settings.USER_PURGE_INTERVAL_SECONDS)
        except TimeoutError:
            pass
    logger.info("user_purge_worker.stopped")
