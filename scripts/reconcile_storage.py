r"""Recomputes every user's stored bytes (user_storage.bytes_used) from the files and file_versions tables.

    .venv\Scripts\python scripts\reconcile_storage.py            # fix every difference and print a summary
    .venv\Scripts\python scripts\reconcile_storage.py --dry-run  # only report
    .venv\Scripts\python scripts\reconcile_storage.py --user <uuid>

Run once after `alembic upgrade head` (the counter table starts empty), and any time you suspect drift.
"""
import argparse
import asyncio
import sys
from pathlib import Path
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.db.session import get_session_factory  # noqa: E402
from app.services import storage_service  # noqa: E402


async def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--user")
    args = ap.parse_args()
    async with get_session_factory()() as db:
        if args.user:
            before, after = await storage_service.reconcile_user(db, UUID(args.user))
            print(f"user {args.user}: counter {before} -> {after}")
        else:
            summary = await storage_service.reconcile_all(db)
            print(f"users checked: {summary['users']}, corrected: {summary['corrected']}")
        if args.dry_run:
            await db.rollback()
            print("(dry run: nothing written)")
        else:
            await db.commit()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
