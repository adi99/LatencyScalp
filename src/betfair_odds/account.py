"""Which betfair-odds.com plan the API key is on, read from the entitlement endpoint.

``GET /betfair/v1/me`` (https://betfair-odds.com/docs) answers 200 even when
the subscription has lapsed, with ``tier`` (null without a subscription),
``active``, ``expires_at`` (epoch ms), ``ws_active`` / ``ws_until`` for the
WebSocket add-on, ``capabilities`` (e.g. ``ws_live``) and ``limits``.

The timing observer only uses the live WebSocket, so a key is usable when it
has an active tier and WebSocket access. Plan ids other than ``scale`` are not
documented. The free Trial has no WebSocket; the 3-day Pro + WS demo, granted
on request, is reported with a ``trial_demo``-style id and includes it.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Optional

from src.pinnacle.account import USER_AGENT
from src.utils.logger import get_logger

logger = get_logger(__name__)

ME_PATH = "/betfair/v1/me"


def is_demo_tier(tier: Optional[str]) -> bool:
    """The 3-day Pro + WS demo: ``trial_demo``, ``demo``, ``full_demo`` and the like."""
    if not tier:
        return False
    token = "".join(ch if ch.isalnum() else "_" for ch in tier.lower())
    return token.startswith(("trial_demo", "demo", "full_demo")) or token.endswith("_demo")


@dataclass(frozen=True)
class BetfairPlan:
    """What the entitlement endpoint says about the key."""

    tier: Optional[str]
    active: bool
    websocket: bool
    demo: bool
    expires_at_ms: Optional[float]
    reason: str

    @property
    def usable(self) -> bool:
        """The timing observer can stream on this key."""
        return self.active and self.websocket

    @property
    def label(self) -> str:
        if self.demo:
            return f"{self.tier} (3-day Pro + WS demo)"
        return self.tier or "no plan"


def classify_betfair_account(body: Any, *, now_ms: Optional[float] = None) -> BetfairPlan:
    """Map a ``/betfair/v1/me`` body onto what the observer needs."""
    if not isinstance(body, Mapping):
        return BetfairPlan(None, False, False, False, None, "entitlement response is not an object")
    tier = body.get("tier") if isinstance(body.get("tier"), str) and body.get("tier") else None
    demo = is_demo_tier(tier)
    expires = body.get("expires_at")
    expires = float(expires) if isinstance(expires, (int, float)) and not isinstance(expires, bool) else None
    now_ms = time.time() * 1000 if now_ms is None else now_ms
    expired = expires is not None and expires <= now_ms
    active = tier is not None and body.get("active") is not False and not expired

    capabilities = body.get("capabilities")
    capabilities = {str(c) for c in capabilities} if isinstance(capabilities, list) else set()
    ws_active = body.get("ws_active")
    websocket = ws_active is True or "ws_live" in capabilities
    if demo and ws_active is None and not capabilities:
        # The demo is Pro + WS; an answer that omits the add-on fields does not take it away.
        websocket = True

    if tier is None:
        reason = "no active betfair-odds subscription"
    elif expired:
        reason = f"plan {tier} has expired"
    elif not active:
        reason = f"plan {tier} is not active"
    elif not websocket:
        reason = f"plan {tier} has no WebSocket access (Pro + WS, Scale, or the WS add-on)"
    else:
        reason = f"plan {tier} with WebSocket access"
    return BetfairPlan(tier, active, websocket, demo, expires, reason)


def fetch_betfair_account(base_url: str, api_key: str, *, timeout_seconds: float = 5.0) -> Any:
    """Read ``/betfair/v1/me`` once (blocking; runs before the event loop starts)."""
    request = urllib.request.Request(
        base_url.rstrip("/") + ME_PATH,
        headers={"x-api-key": api_key, "Accept": "application/json", "User-Agent": USER_AGENT},
    )
    with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
        return json.loads(response.read().decode("utf-8"))


def detect_betfair_plan(
    base_url: str,
    api_key: str,
    *,
    fetch: Callable[..., Any] = fetch_betfair_account,
    timeout_seconds: float = 5.0,
) -> Optional[BetfairPlan]:
    """The key's plan, or None when the entitlement endpoint cannot be read."""
    try:
        body = fetch(base_url, api_key, timeout_seconds=timeout_seconds)
    except (urllib.error.URLError, OSError, ValueError, TimeoutError) as error:
        logger.warning("betfair-odds entitlement endpoint %s could not be read: %s", ME_PATH, error)
        return None
    return classify_betfair_account(body)
