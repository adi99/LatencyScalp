"""Pinnodds upstream freshness: the /health signal and the plan's REST budget.

Pinnodds documents how to detect stale prices (https://pinnodds.com/docs#staleness):

- REST responses carry ``X-Data-Status`` / ``X-Data-Age-Ms`` / ``X-Data-Board``
  (checked on every snapshot in ``sse.py``).
- The SSE and WebSocket streams carry no such signal: "on a push stream,
  silence is the signal: poll /health alongside it". ``/health`` reports
  ``status`` (healthy | degraded), ``live_write_age_ms`` (time since the last
  live write) and ``source`` (ws | rest | none) for the live feed.

``PinnoddsHealthMonitor`` follows that: it checks ``/health`` at startup, on a
slow schedule, and whenever the drop stream has delivered no data frame for a
while (keep-alive comments do not count). While the live feed is degraded,
has fallen back from its WebSocket upstream, or has not written within the
staleness limit, new entries are blocked; a later healthy check clears it.
Drop alerts keep fresh-looking ``alerted`` stamps in those states, so the
per-alert age check alone cannot catch them.

``/health`` costs a request on the plan like any REST call, and the Stream plan
allows 20 per minute, 100 per hour and 100 per day across every REST call.
``PinnoddsRestBudget`` counts the plan's fixed windows for all Pinnodds REST
traffic (snapshots, entry verification, /health) and keeps part of each window
for /health, so a busy day cannot leave the bot unable to check the feed, and
the bot never runs into a 429 that lasts until UTC midnight.
"""

from __future__ import annotations

import asyncio
import math
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional

import aiohttp

from src.utils.logger import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class PinnoddsPlan:
    """A Pinnodds plan's REST limits and how often the bot checks /health on it."""

    name: str
    per_second: Optional[int]
    per_minute: Optional[int]
    per_hour: Optional[int]
    per_day: Optional[int]
    # Requests of each window kept for /health.
    health_reserve: Dict[str, int]
    # Scheduled /health check interval, and the shortest gap between checks
    # (silence-triggered checks and rechecks while degraded).
    check_interval_seconds: float
    min_check_gap_seconds: float


# https://pinnodds.com/docs#rate-limits. Only plans that include the SSE drop
# stream can run the bot (Trial and Pro answer /odds-drop with plan_lacks_sse).
PLANS: Dict[str, PinnoddsPlan] = {
    # 100 requests a day: /health at most every 15 minutes (96/day), with 50 of
    # the day kept for it; snapshots and verification share the rest.
    "stream": PinnoddsPlan("Stream", None, 20, 100, 100,
                           health_reserve={"minute": 2, "hour": 50, "day": 50},
                           check_interval_seconds=3600.0, min_check_gap_seconds=900.0),
    "pro_sse": PinnoddsPlan("Pro + SSE", 10, None, None, None,
                            health_reserve={"second": 1},
                            check_interval_seconds=5.0, min_check_gap_seconds=2.0),
    "scale": PinnoddsPlan("Scale", 30, None, None, None,
                          health_reserve={"second": 1},
                          check_interval_seconds=2.0, min_check_gap_seconds=1.0),
}
PLAN_CHOICES = tuple(PLANS)


class PinnoddsRestBudget:
    """Counts Pinnodds REST requests against the plan's fixed windows.

    Pinnodds enforces per-key fixed windows (calendar second, minute, hour and
    UTC day). A request is allowed only while every window has room; requests
    other than /health must also leave the window's health reserve unused.
    """

    WINDOW_SECONDS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}

    def __init__(self, plan: PinnoddsPlan, clock: Callable[[], float] = time.time):
        self.plan = plan
        self._clock = clock
        self._limits = {
            window: limit for window, limit in (
                ("second", plan.per_second), ("minute", plan.per_minute),
                ("hour", plan.per_hour), ("day", plan.per_day),
            ) if limit
        }
        self._counts: Dict[str, tuple] = {}
        self.denied = 0

    def try_acquire(self, *, health: bool = False) -> bool:
        """Take one request from every window, or none and return False."""
        now = self._clock()
        current = {}
        for window, limit in self._limits.items():
            index = int(now // self.WINDOW_SECONDS[window])
            started, used = self._counts.get(window, (index, 0))
            used = used if started == index else 0
            reserve = 0 if health else self.plan.health_reserve.get(window, 0)
            if used + 1 > limit - reserve:
                self.denied += 1
                return False
            current[window] = (index, used)
        for window, (index, used) in current.items():
            self._counts[window] = (index, used + 1)
        return True

    def used(self) -> Dict[str, int]:
        """Requests counted in each window so far."""
        now = self._clock()
        used = {}
        for window in self._limits:
            index = int(now // self.WINDOW_SECONDS[window])
            started, count = self._counts.get(window, (index, 0))
            used[window] = count if started == index else 0
        return used


class PinnoddsHealthMonitor:
    """Keeps the live feed's health from Pinnodds /health, within the plan's budget."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        budget: PinnoddsRestBudget,
        max_write_age_seconds: float,
        data_silence_seconds: Callable[[], Optional[float]],
        silence_threshold_seconds: float = 180.0,
        clock: Callable[[], float] = time.monotonic,
        session: Optional[aiohttp.ClientSession] = None,
        tick_seconds: float = 1.0,
        errors: Optional[Any] = None,
        evidence_ttl_seconds: float = 30.0,
        wall_clock: Callable[[], float] = time.time,
    ):
        self._url = base_url.rstrip("/") + "/health"
        if not math.isfinite(evidence_ttl_seconds) or evidence_ttl_seconds <= 0:
            raise ValueError("Health evidence TTL must be finite and positive")
        self.evidence_ttl_seconds = evidence_ttl_seconds
        # ProviderErrorLog shared with the stream, for the dashboard.
        self._errors = errors
        self._api_key = api_key
        self._budget = budget
        self._max_write_age_ms = max_write_age_seconds * 1000
        self._data_silence_seconds = data_silence_seconds
        self._silence_threshold = silence_threshold_seconds
        self._clock = clock
        self._wall_clock = wall_clock
        self._session = session
        self._owns_session = session is None
        self._tick = tick_seconds
        self._task: Optional[asyncio.Task] = None
        self._last_check: Optional[float] = None
        self._last_success: Optional[float] = None
        self._last_attempted_at: Optional[float] = None
        self._last_successful_at: Optional[float] = None
        self.degraded_reason: Optional[str] = None
        self.last_health: Optional[Dict[str, Any]] = None
        self.stats = {"checks": 0, "failures": 0, "skipped_budget": 0, "degraded_checks": 0}

    @property
    def degraded(self) -> bool:
        """Compatibility entry gate: unknown and expired evidence also block buys."""
        return self.state != "healthy"

    @property
    def state(self) -> str:
        if self._last_success is None:
            return "unknown"
        if self._clock() - self._last_success >= self.evidence_ttl_seconds:
            return "expired"
        return "degraded" if self.degraded_reason is not None else "healthy"

    @property
    def reason(self) -> Optional[str]:
        if self.state == "unknown":
            return "No successful Pinnodds health check"
        if self.state == "expired":
            return "Pinnodds health evidence expired"
        return self.degraded_reason

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="pinnodds-health")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def _run(self) -> None:
        while True:
            try:
                if self._due():
                    await self.check()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Pinnodds health check failed")
            await asyncio.sleep(self._tick)

    def _due(self) -> bool:
        """Startup, the schedule, stream silence, or a recheck while degraded."""
        if self._last_check is None:
            return True
        since = self._clock() - self._last_check
        if since >= self._budget.plan.check_interval_seconds:
            return True
        if since < self._budget.plan.min_check_gap_seconds:
            return False
        silence = self._data_silence_seconds()
        return self.degraded or (silence is not None and silence >= self._silence_threshold)

    async def check(self) -> None:
        """Ask /health once, if the budget allows, and update the degraded state."""
        self._last_check = self._clock()
        self._last_attempted_at = self._wall_clock()
        if not self._budget.try_acquire(health=True):
            self.stats["skipped_budget"] += 1
            return
        self.stats["checks"] += 1
        try:
            if self._session is None:
                self._session = aiohttp.ClientSession()
            async with self._session.get(
                self._url, headers={"x-api-key": self._api_key, "x-portal-apikey": self._api_key},
                timeout=aiohttp.ClientTimeout(total=5),
            ) as response:
                if response.status != 200:
                    try:
                        body = await response.json(content_type=None)
                        code = body.get("error") if isinstance(body, dict) else None
                    except Exception:
                        code = None
                    if self._errors is not None:
                        self._errors.record("health", response.status, code)
                    raise ValueError(f"HTTP {response.status}")
                health = await response.json(content_type=None)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            # Failed attempts never renew the evidence lease.
            self.stats["failures"] += 1
            if self._errors is not None and not isinstance(error, ValueError):
                self._errors.record("health", None, detail=f"{type(error).__name__}: {error}")
            logger.warning("Pinnodds /health unavailable: %s", error)
            return
        if self._errors is not None:
            self._errors.clear("health")
        self._apply(health if isinstance(health, dict) else {})

    def _apply(self, health: Dict[str, Any]) -> None:
        was_blocked = self.degraded
        self._last_success = self._clock()
        self._last_successful_at = self._wall_clock()
        self.last_health = {key: health.get(key) for key in
                            ("status", "degraded_reason", "live_write_age_ms", "source", "events_in_store")}
        reason = self._degraded_reason(health)
        if reason and not was_blocked:
            logger.critical("Pinnodds live feed is not usable (%s); new entries are blocked", reason)
        elif not reason and was_blocked:
            logger.warning("Pinnodds live feed healthy again; entries allowed")
        if reason:
            self.stats["degraded_checks"] += 1
        if self._errors is not None:
            if reason:
                self._errors.record("upstream", None, "upstream_degraded", reason)
            else:
                self._errors.clear("upstream")
        self.degraded_reason = reason

    def _degraded_reason(self, health: Dict[str, Any]) -> Optional[str]:
        status = health.get("status")
        if status != "healthy":
            return f"status {status!r}: {health.get('degraded_reason') or 'no reason given'}"
        source = health.get("source")
        if source != "ws":
            # Without the WebSocket upstream, prices arrive by REST polling:
            # slower than the lag this strategy trades.
            return f"live source {source!r}, not the WebSocket upstream"
        try:
            age = float(health.get("live_write_age_ms"))
        except (TypeError, ValueError):
            return "live_write_age_ms missing"
        if not math.isfinite(age) or age < 0:
            return "live_write_age_ms invalid"
        if age > self._max_write_age_ms:
            return f"no live write for {age / 1000:.1f}s (limit {self._max_write_age_ms / 1000:.0f}s)"
        return None

    def status(self) -> Dict[str, Any]:
        return {
            "state": self.state,
            "degraded": self.degraded,
            "reason": self.reason,
            "evidence_ttl_seconds": self.evidence_ttl_seconds,
            "last_attempted_monotonic": self._last_check,
            "last_successful_monotonic": self._last_success,
            "last_attempted_at": self._last_attempted_at,
            "last_successful_at": self._last_successful_at,
            "seconds_since_success": None if self._last_success is None else self._clock() - self._last_success,
            "last_health": self.last_health,
            "seconds_since_check": None if self._last_check is None else self._clock() - self._last_check,
            "data_silence_seconds": self._data_silence_seconds(),
            "plan": self._budget.plan.name,
            "rest_used": self._budget.used(),
            "rest_denied": self._budget.denied,
            **self.stats,
        }
