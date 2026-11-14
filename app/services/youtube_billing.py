"""The billing reserve of a YouTube transcript attempt (integration plan 4.2, 4.4.4, 4.6, P7).

One reserve per ATTEMPT: idempotency_key "{document_id}:{attempt}", kind RESERVE_KIND_YOUTUBE_VIDEO. attempt is 1 for a new
source and +1 for every user-initiated retry (persisted on the source row). Worker retries inside an attempt (the in-process
fetch retries, a lease takeover after a crash) reuse that attempt's hold and never reserve again.

  off      no call, no events (exactly today's behaviour).
  shadow   call billing, log `billing_shadow_decision`, ALWAYS proceed (a deny / failure carries no hold).
  enforce  a deny becomes the plan 4.6 error (429 limit.monthly, 403, 402) and nothing is created or enqueued. Billing
           unreachable (timeout, breaker open): 503 billing_unavailable. YouTube costs proxy money and is not essential, so
           there is no degraded mode.
"""

from dataclasses import dataclass
from typing import Optional
from uuid import UUID

from app.clients.billing_client import BillingClient, BillingUnavailable
from app.core.billing_messages import BillingDeniedError
from app.core.config import settings
from app.core.logging import get_logger
from app.core.metrics import billing_reserve_total

logger = get_logger(__name__)

_UPGRADE_REASONS = {"daily_limit", "monthly_limit", "model_not_in_plan"}


@dataclass
class YoutubeGrant:
    hold_id: Optional[str]           # None in shadow when billing denied or could not answer


def billing_active() -> bool:
    return settings.BILLING_ENFORCEMENT != "off"


class YoutubeBilling:
    def __init__(self, client: BillingClient, entitlements=None):
        self.client = client
        self.entitlements = entitlements

    async def reserve(self, user_id: UUID, document_id: UUID, attempt: int) -> Optional[YoutubeGrant]:
        mode = settings.BILLING_ENFORCEMENT
        if mode == "off":
            return None
        key = f"{document_id}:{attempt}"
        try:
            result = await self.client.check_and_reserve(str(user_id), key)
        except BillingUnavailable as e:
            billing_reserve_total.labels(mode=mode, decision="unavailable", reason=e.reason).inc()
            logger.warning("billing_shadow_decision" if mode == "shadow" else "billing_unavailable",
                           decision="unavailable", reason=e.reason, key=key)
            if mode == "shadow":
                return YoutubeGrant(None)
            raise BillingDeniedError("billing_unavailable") from e
        decision = "allow" if result.allowed else "deny"
        billing_reserve_total.labels(mode=mode, decision=decision, reason=result.deny_reason).inc()
        if mode == "shadow":
            logger.info("billing_shadow_decision", decision=decision, reason=result.deny_reason, key=key)
            return YoutubeGrant(result.hold_id if result.allowed else None)
        if not result.allowed:
            raise BillingDeniedError(result.deny_reason, upgrade_to=await self._upgrade_to(user_id, result.deny_reason))
        return YoutubeGrant(result.hold_id)

    async def release(self, user_id: UUID, hold_id: Optional[str], reason: str = "cancelled") -> None:
        """Compensation: gives a reservation back when nothing was enqueued. Never raises."""
        if not hold_id:
            return
        try:
            await self.client.release(str(user_id), hold_id, reason)
        except Exception as e:  # noqa: BLE001
            logger.error("billing_release_failed", error=str(e))

    async def _upgrade_to(self, user_id: UUID, reason: str) -> Optional[str]:
        if reason not in _UPGRADE_REASONS or self.entitlements is None:
            return None
        try:
            from app.services.entitlements_service import upgrade_to
            return upgrade_to(await self.entitlements.get(user_id))
        except Exception:  # noqa: BLE001
            return None


_instance: YoutubeBilling | None = None


def get_youtube_billing() -> YoutubeBilling:
    global _instance
    if _instance is None:
        from app.clients.billing_client import billing_client
        from app.services.entitlements_service import get_entitlements_service
        _instance = YoutubeBilling(billing_client, get_entitlements_service())
    return _instance
