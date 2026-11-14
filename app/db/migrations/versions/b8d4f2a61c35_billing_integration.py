"""billing integration: user_storage, user_upload_blocks, user_deletions, youtube billing columns

Revision ID: b8d4f2a61c35
Revises: a7c3e1d94b20
Create Date: 2026-11-14 00:00:00.000000

Additive. `user_storage` starts empty: run `python scripts/reconcile_storage.py` once after migrating to fill it from the files
table (until then a user without a row counts as 0 bytes). The new youtube_sources columns default to attempt 1 / no hold /
no event written. Rollback (`alembic downgrade a7c3e1d94b20`) drops the three tables and the three columns.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = 'b8d4f2a61c35'
down_revision: Union[str, None] = 'a7c3e1d94b20'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'user_storage',
        sa.Column('user_id', sa.UUID(), primary_key=True),
        sa.Column('bytes_used', sa.BigInteger(), server_default='0', nullable=False),
        sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.CheckConstraint('bytes_used >= 0', name='ck_user_storage_non_negative'),
    )
    op.create_table(
        'user_upload_blocks',
        sa.Column('user_id', sa.UUID(), primary_key=True),
        sa.Column('reason', sa.String(length=60), server_default='storage_payment_required', nullable=False),
        sa.Column('blocked_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    )
    op.create_table(
        'user_deletions',
        sa.Column('user_id', sa.UUID(), primary_key=True),
        sa.Column('deleted_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.Column('purge_after', sa.DateTime(timezone=True), nullable=False),
        sa.Column('purged_at', sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column('youtube_sources', sa.Column('billing_attempt', sa.Integer(), server_default='1', nullable=False))
    op.add_column('youtube_sources', sa.Column('billing_hold_id', sa.String(length=64), nullable=True))
    op.add_column('youtube_sources', sa.Column('billing_event_attempt', sa.Integer(), server_default='0', nullable=False))


def downgrade() -> None:
    op.drop_column('youtube_sources', 'billing_event_attempt')
    op.drop_column('youtube_sources', 'billing_hold_id')
    op.drop_column('youtube_sources', 'billing_attempt')
    op.drop_table('user_deletions')
    op.drop_table('user_upload_blocks')
    op.drop_table('user_storage')
