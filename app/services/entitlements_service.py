"""Per-user entitlements (plan limits), cached IN PROCESS (this service has no Redis).

  fresh   the last GetEntitlements answer, valid ENTITLEMENTS_CACHE_SECONDS (60 s)
  stale   the same value kept ENTITLEMENTS_STALE_SECONDS (1 h): used only when billing is unreachable
  nothing cached + billing unreachable -> the bundled Free limits (source "free_fallback")

Same keys and fallback order as conversation-service (ent:{user_id} / ent:stale:{user_id}), held in a per-process dict
instead of Redis. Each replica therefore consumes entitlements.changed / user.deleted itself (its own consumer group,
see app/events/billing_events_consumer.py) and drops its own copy. -1 means unlimited everywhere.
"""

import time
from typing import Callable, Optional

from app.clients.billing_client import BillingClient, BillingUnavailable, EntitlementsData
from app.core.config import settings
from app.core.logging import get_logger
from app.core.plan_defaults import FREE_LIMITS, next_plan

logger = get_logger(__name__)


def free_entitlements(user_id) -> EntitlementsData:
    return EntitlementsData(user_id=str(user_id), plan_code="free", limits=dict(FREE_LIMITS), source="free_fallback")


def limit_of(ent: EntitlementsData, name: str) -> int:
    """The limit's value; -1 = unlimited. A limit missing from the answer falls back to the Free value."""
    value = ent.limits.get(name)
    return int(value) if value is not None else FREE_LIMITS.get(name, 0)


def upgrade_to(ent: EntitlementsData) -> Optional[str]:
    return next_plan(ent.plan_code)


class EntitlementsService:
    def __init__(self, billing: BillingClient, clock: Callable[[], float] = time.monotonic):
        self.billing = billing
        self.clock = clock
        self._fresh: dict[str, tuple[float, EntitlementsData]] = {}
        self._stale: dict[str, tuple[float, EntitlementsData]] = {}

    async def get(self, user_id) -> EntitlementsData:
        uid, now = str(user_id), self.clock()
        hit = self._fresh.get(uid)
        if hit is not None and hit[0] > now:
            return hit[1]
        try:
            ent = await self.billing.get_entitlements(uid)
        except BillingUnavailable as e:
            stale = self._stale.get(uid)
            if stale is not None and stale[0] > now:
                logger.warning("entitlements_stale_used", reason=e.reason)
                return EntitlementsData(**{**stale[1].__dict__, "source": "stale"})
            logger.warning("entitlements_free_fallback", reason=e.reason)
            return free_entitlements(uid)
        self._fresh[uid] = (now + settings.ENTITLEMENTS_CACHE_SECONDS, ent)
        self._stale[uid] = (now + settings.ENTITLEMENTS_STALE_SECONDS, ent)
        return ent

    def invalidate(self, user_id) -> None:
        """Drops both copies (entitlements.changed, user.deleted)."""
        uid = str(user_id)
        self._fresh.pop(uid, None)
        self._stale.pop(uid, None)


_service: EntitlementsService | None = None


def get_entitlements_service() -> EntitlementsService:
    global _service
    if _service is None:
        from app.clients.billing_client import billing_client
        _service = EntitlementsService(billing_client)
    return _service
