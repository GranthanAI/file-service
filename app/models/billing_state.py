"""Tables added for the billing integration (plan P7). All additive."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import BigInteger, CheckConstraint, DateTime, String, func
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class UserStorage(Base):
    """Bytes of stored content per user (every stored version of every file that is not DELETED). Updated in the same
    transaction as each change to stored content; storage_service.reconcile_* recomputes it from the files table."""

    __tablename__ = "user_storage"
    __table_args__ = (CheckConstraint("bytes_used >= 0", name="ck_user_storage_non_negative"),)

    user_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    bytes_used: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class UserUploadBlock(Base):
    """Pay-as-you-go users whose storage is unpaid (storage.payment_required): initiate returns 402 until the next
    entitlements.changed for the user clears the row."""

    __tablename__ = "user_upload_blocks"

    user_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    reason: Mapped[str] = mapped_column(String(60), nullable=False, default="storage_payment_required")
    blocked_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class UserDeletion(Base):
    """user.deleted: the user's files are hidden at once (404 on every route) and purged after `purge_after`."""

    __tablename__ = "user_deletions"

    user_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    deleted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    purge_after: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    purged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
