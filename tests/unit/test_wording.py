"""L3: user-facing copy follows the wording rules (no limit / quota / denied / ... in what users read)."""

import pytest

from app.core.billing_messages import BEST_SWITCHED_MESSAGE, BILLING_DENIALS, PLAN_LIMIT_COPY, plan_limit_message
from app.core.exceptions import InvalidContentTypeError, UploadSizeExceededError
from app.youtube.provider import SAFE_MESSAGES

BANNED = ("limit", "limited", "restricted", "locked", "blocked", "denied", "quota", "not allowed", "only",
          "exceeded", "insufficient", "upgrade required")


def texts():
    out = [m for k, (_, _, m) in BILLING_DENIALS.items() if k != "account_blocked"] + [BEST_SWITCHED_MESSAGE]
    out += [plan_limit_message(k, u) for k in [*PLAN_LIMIT_COPY, "other"] for u in (True, False)]
    out += list(SAFE_MESSAGES.values())
    out += [str(UploadSizeExceededError(10 * 1024 * 1024 + 1, 10 * 1024 * 1024)), str(UploadSizeExceededError(0, 5)),
            str(InvalidContentTypeError("application/x-msdownload"))]
    return out


@pytest.mark.parametrize("text", texts())
def test_no_banned_words(text):
    low = text.lower()
    assert not [w for w in BANNED if w in low], text


def test_plan_limit_copy_offers_plans_only_when_a_bigger_plan_exists():
    assert plan_limit_message("storage_mb", True) == "Your storage is full. Delete files you no longer need, or see plans for more."
    assert plan_limit_message("storage_mb", False) == "Your storage is full. Delete files you no longer need."
