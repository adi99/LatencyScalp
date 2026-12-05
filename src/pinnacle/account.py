"""Which Pinnodds plan the API key is on, read from the account endpoint.

``GET /panel/api/me`` (REST key auth, https://pinnodds.com/llms-full.txt)
describes the key's account: ``plan.id``, ``plan.label``, ``plan.limits``
(``perMin`` / ``perHour`` / ``perDay``, or a per-second limit),
``plan.features.sse`` and ``plan_expires_at`` (epoch milliseconds, null when
it never expires). The bot maps that onto its own plan names (``stream``,
``pro_sse``, ``scale``), which set the REST budget, how often ``/health`` is
checked, REST entry verification and volleyball.

Paid plan ids are not documented (``trial`` and ``stream_30d`` are the only
ones seen), so the REST limits the server actually enforces decide the plan,
and the id is only a fallback. A plan without the drop stream (Trial, Pro)
cannot run the bot at all, which is reported before connecting rather than
discovered as a 403 afterwards.
"""

from __future__ import annotations

import json
import math
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Optional

from src.utils.logger import get_logger

logger = get_logger(__name__)

ACCOUNT_PATH = "/panel/api/me"

# pinnodds.com sits behind Cloudflare, which answers urllib's default
# "Python-urllib/3.x" User-Agent with 403 (error 1010, banned browser
# signature). Any named client is let through.
USER_AGENT = "LatencyScalp (+https://github.com/adi99/LatencyScalp)"


@dataclass(frozen=True)
class PlanDetection:
    """What the account endpoint says about the key's plan."""

    plan: Optional[str]          # stream | pro_sse | scale; None when it cannot be told
    sse: Optional[bool]          # the plan includes the drop stream; None when unknown
    expired: bool
    plan_id: Optional[str]
    label: Optional[str]
    reason: str                  # how the plan was decided, or why it could not be

    @property
    def usable(self) -> bool:
        """The bot can stream on this plan."""
        return self.plan is not None and self.sse is True and not self.expired


def _limit(limits: Mapping[str, Any], *names: str) -> Optional[float]:
    for name in names:
        value = limits.get(name)
        if isinstance(value, bool) or value is None:
            continue
        try:
            value = float(value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(value) and value > 0:
            return value
    return None


def _plan_from_id(plan_id: str) -> tuple[Optional[str], Optional[bool]]:
    """(bot plan, includes SSE) from a plan id such as ``stream_30d``."""
    token = "".join(ch if ch.isalnum() else "_" for ch in plan_id.lower())
    if token.startswith("scale"):
        return "scale", True
    if token.startswith(("pro_sse", "prosse", "pro_plus_sse", "pro__sse")):
        return "pro_sse", True
    if token.startswith("stream"):
        return "stream", True
    if token.startswith(("trial_demo", "full_demo", "demo")) or token.endswith("_demo"):
        # The 3-day full demo ("trial_demo", "Trial · 3-day full demo"): SSE and
        # 10 requests a second, like Pro + SSE. Checked before "trial", which
        # alone is the free plan without the stream.
        return "pro_sse", True
    if token.startswith(("trial", "free")):
        return None, False
    # Anything else, including a "pro..." id that might be Pro + SSE under an
    # undocumented name, is not refused on a guess: PINNODDS_PLAN stands, and
    # the stream itself answers plan_lacks_sse if the plan really lacks it.
    return None, None


def classify_account(account: Any, *, now_ms: Optional[float] = None) -> PlanDetection:
    """Map a ``/panel/api/me`` body onto the bot's plan names."""
    if not isinstance(account, Mapping) or not isinstance(account.get("plan"), Mapping):
        return PlanDetection(None, None, False, None, None, "account response has no plan")
    plan = account["plan"]
    plan_id = plan.get("id") if isinstance(plan.get("id"), str) else None
    label = plan.get("label") if isinstance(plan.get("label"), str) else None
    id_plan, id_sse = _plan_from_id(plan_id) if plan_id else (None, None)

    features = plan.get("features")
    feature_sse = features.get("sse") if isinstance(features, Mapping) else None
    sse = feature_sse if isinstance(feature_sse, bool) else id_sse

    expiry = account.get("plan_expires_at")
    now_ms = time.time() * 1000 if now_ms is None else now_ms
    expired = (isinstance(expiry, (int, float)) and not isinstance(expiry, bool)
               and expiry <= now_ms)
    status = account.get("status")
    if isinstance(status, str) and status.lower() in {"expired", "inactive", "suspended", "disabled"}:
        expired = True

    limits = plan.get("limits") if isinstance(plan.get("limits"), Mapping) else {}
    per_second = _limit(limits, "perSec", "perSecond", "per_second")
    windowed = _limit(limits, "perDay", "perHour", "perMin", "per_day", "per_hour", "per_minute")
    if per_second is not None and per_second >= 30:
        detected, reason = "scale", f"{per_second:g} REST requests a second"
    elif per_second is not None and per_second >= 10:
        detected, reason = "pro_sse", f"{per_second:g} REST requests a second"
    elif per_second is None and windowed is not None:
        # Minute, hour and day caps: Stream's trial-class REST allowance.
        detected, reason = "stream", "minute/hour/day REST caps"
    elif id_plan is not None:
        detected, reason = id_plan, f"plan id {plan_id!r}"
    else:
        detected, reason = None, f"unrecognised plan {plan_id or label or '(no id)'!r}"
    if sse is False:
        detected = None
        reason = f"plan {label or plan_id or '(unnamed)'} does not include the SSE drop stream"
    return PlanDetection(detected, sse, expired, plan_id, label, reason)


def fetch_account(base_url: str, api_key: str, *, timeout_seconds: float = 5.0) -> Any:
    """Read ``/panel/api/me`` once (blocking; runs before the event loop starts)."""
    request = urllib.request.Request(
        base_url.rstrip("/") + ACCOUNT_PATH,
        headers={"x-api-key": api_key, "Accept": "application/json", "User-Agent": USER_AGENT},
    )
    with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
        return json.loads(response.read().decode("utf-8"))


def detect_plan(
    base_url: str,
    api_key: str,
    *,
    fetch: Callable[..., Any] = fetch_account,
    timeout_seconds: float = 5.0,
) -> Optional[PlanDetection]:
    """The key's plan, or None when the account endpoint cannot be read."""
    try:
        account = fetch(base_url, api_key, timeout_seconds=timeout_seconds)
    except (urllib.error.URLError, OSError, ValueError, TimeoutError) as error:
        logger.warning("Pinnodds account endpoint %s could not be read: %s", ACCOUNT_PATH, error)
        return None
    return classify_account(account)
