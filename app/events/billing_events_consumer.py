"""Consumers of events from billing and auth (integration plan 4.3).

Two loops, because they have different delivery needs:

  run_billing_events_consumer       ONE consumer group shared by all replicas, deduped through processed_event_ids:
                                      user.deleted           -> block the user's files, schedule the purge (P7e)
                                      storage.payment_required -> upload block (P7d)
                                      entitlements.changed   -> clear that block (P7d)
  run_entitlements_cache_consumer   a consumer group PER PROCESS (every replica must see every event): drops that user's
                                    in-process entitlements. Idempotent, so no dedupe table (and a shared processed_event
                                    row would make the second replica skip the event).
"""

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone
from uuid import UUID

from aiokafka import AIOKafkaConsumer
from sqlalchemy import delete
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.logging import get_logger
from app.core.sentry import capture_consumer_error
from app.models.billing_state import UserDeletion, UserUploadBlock
from app.repositories.processed_event_repository import ProcessedEventRepository
from app.services.entitlements_service import get_entitlements_service

logger = get_logger(__name__)

CONSUMER_NAME = "billing_events"


def _user_id(payload: dict) -> UUID | None:
    try:
        return UUID(str(payload.get("user_id")))
    except ValueError:
        return None


async def process_message(db: AsyncSession, topic: str, payload: dict) -> None:
    """One already-decoded event. Duplicates (same event_id) are no-ops; every effect is idempotent anyway."""
    try:
        event_id = UUID(str(payload.get("event_id")))
    except ValueError:
        logger.warning("billing_events.no_event_id", topic=topic)
        return
    user_id = _user_id(payload)
    if user_id is None:
        logger.warning("billing_events.no_user_id", topic=topic)
        return
    if not await ProcessedEventRepository.mark_if_new(db, event_id, CONSUMER_NAME):
        logger.info("billing_events.duplicate", event_id=str(event_id), topic=topic)
        await db.commit()
        return

    if topic == settings.USER_DELETED_TOPIC:
        now = datetime.now(timezone.utc)
        await db.execute(
            insert(UserDeletion)
            .values(user_id=user_id, deleted_at=now, purge_after=now + timedelta(days=settings.USER_FILE_RETENTION_DAYS))
            .on_conflict_do_nothing(index_elements=["user_id"])          # a replay keeps the first deletion time
        )
        await db.execute(delete(UserUploadBlock).where(UserUploadBlock.user_id == user_id))
        logger.info("user_deleted_scheduled", user_id=str(user_id))
    elif topic == settings.STORAGE_PAYMENT_REQUIRED_TOPIC:
        await db.execute(insert(UserUploadBlock).values(user_id=user_id).on_conflict_do_nothing(index_elements=["user_id"]))
        logger.info("upload_blocked", user_id=str(user_id))
    elif topic == settings.ENTITLEMENTS_CHANGED_TOPIC:
        await db.execute(delete(UserUploadBlock).where(UserUploadBlock.user_id == user_id))
    await db.commit()
    # this replica's own cache too (the per-process consumer covers the other replicas)
    get_entitlements_service().invalidate(user_id)


def invalidate_cache_for(topic: str, payload: dict) -> None:
    if topic in (settings.ENTITLEMENTS_CHANGED_TOPIC, settings.USER_DELETED_TOPIC):
        user_id = _user_id(payload)
        if user_id is not None:
            get_entitlements_service().invalidate(user_id)


async def _loop(consumer: AIOKafkaConsumer, stop_event: asyncio.Event, handle, name: str) -> None:
    await consumer.start()
    logger.info(f"{name}.started")
    try:
        while not stop_event.is_set():
            try:
                result = await consumer.getmany(
                    timeout_ms=settings.KAFKA_CONSUMER_POLL_TIMEOUT_MS, max_records=settings.KAFKA_CONSUMER_MAX_RECORDS)
            except Exception:
                logger.exception(f"{name}.poll_failed")
                await asyncio.sleep(1)
                continue
            for tp, records in result.items():
                for record in records:
                    try:
                        payload = json.loads(record.value)
                        if not isinstance(payload, dict):
                            raise ValueError("not an object")
                    except (json.JSONDecodeError, TypeError, ValueError):
                        logger.warning(f"{name}.bad_message", topic=tp.topic)
                        continue
                    try:
                        await handle(tp.topic, payload)
                    except Exception as exc:
                        logger.exception(f"{name}.event_failed", topic=tp.topic)
                        capture_consumer_error(exc, (tp.topic, tp.partition, record.offset))  # once per event, not per redelivery
    finally:
        await consumer.stop()
        logger.info(f"{name}.stopped")


def _topics() -> tuple[str, ...]:
    return (settings.ENTITLEMENTS_CHANGED_TOPIC, settings.USER_DELETED_TOPIC, settings.STORAGE_PAYMENT_REQUIRED_TOPIC)


async def run_billing_events_consumer(session_factory: async_sessionmaker[AsyncSession], stop_event: asyncio.Event) -> None:
    consumer = AIOKafkaConsumer(
        *_topics(), bootstrap_servers=settings.KAFKA_BROKERS, group_id=f"{settings.KAFKA_CONSUMER_GROUP_ID}-billing-events",
        auto_offset_reset="earliest", enable_auto_commit=True)

    async def handle(topic: str, payload: dict) -> None:
        async with session_factory() as db:
            await process_message(db, topic, payload)

    await _loop(consumer, stop_event, handle, "billing_events_consumer")


async def run_entitlements_cache_consumer(stop_event: asyncio.Event) -> None:
    consumer = AIOKafkaConsumer(
        settings.ENTITLEMENTS_CHANGED_TOPIC, settings.USER_DELETED_TOPIC, bootstrap_servers=settings.KAFKA_BROKERS,
        group_id=f"{settings.KAFKA_CONSUMER_GROUP_ID}-ent-{uuid.uuid4().hex[:8]}", auto_offset_reset="latest",
        enable_auto_commit=True)

    async def handle(topic: str, payload: dict) -> None:
        invalidate_cache_for(topic, payload)

    await _loop(consumer, stop_event, handle, "entitlements_cache_consumer")
