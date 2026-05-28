"""REST poller for Pinnodds market data."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import urljoin

import aiohttp

from ..utils.logger import get_logger
from .sports import resolve_pinnodds_sports
from .sse import PinnoddsSSEClient

logger = get_logger(__name__)


class PinnoddsRESTPoller(PinnoddsSSEClient):
    """Poll Pinnodds REST endpoints and emit the same callback shape as SSE."""

    VALID_MODES = {"drops", "live", "prematch"}
    VALID_DROP_MODES = {"live", "prematch"}

    def __init__(
        self,
        base_url: str,
        api_key: str,
        mode: str = "drops",
        poll_seconds: float = 900.0,
        daily_request_budget: int = 100,
        drops_mode: str = "live",
        min_drop_pct: float = 2.0,
        max_age_seconds: int = 900,
        markets: str = "moneyline",
        periods: str = "0",
        limit: Optional[int] = None,
        use_since: bool = True,
        budget_state_path: Optional[str] = "./logs/pinnodds_rest_budget.json",
        max_concurrent_tasks: int = 1000,
        max_concurrent_callbacks: int = 100,
        drop_book_max_age_seconds: float = 300.0,
        drop_book_coherence_seconds: float = 10.0,
    ):
        super().__init__(
            sse_url=base_url,
            api_key=api_key,
            max_concurrent_tasks=max_concurrent_tasks,
            max_concurrent_callbacks=max_concurrent_callbacks,
            drop_book_max_age_seconds=drop_book_max_age_seconds,
            drop_book_coherence_seconds=drop_book_coherence_seconds,
        )
        self.base_url = base_url.rstrip("/") + "/"
        self.mode = mode.strip().lower()
        self.poll_seconds = poll_seconds
        self.daily_request_budget = daily_request_budget
        self.drops_mode = drops_mode.strip().lower()
        self.min_drop_pct = min_drop_pct
        self.max_age_seconds = max_age_seconds
        self.markets = markets.strip() if markets else ""
        self.periods = periods.strip() if periods else ""
        self.limit = limit
        self.use_since = use_since
        self.budget_state_path = Path(budget_state_path) if budget_state_path else None

        self.request_count = 0
        self.payload_count = 0
        self.rest_errors = 0
        self.rate_limit_count = 0
        self.last_request_at: Optional[float] = None
        self.last_http_response_at: Optional[float] = None
        self.retry_after_until: Optional[float] = None
        self._last_by_sport: dict[int, Any] = {}
        self._budget_day = self._utc_day()
        self._load_budget_state()

        if self.mode not in self.VALID_MODES:
            raise ValueError(f"Unsupported Pinnodds REST mode: {mode}")
        if self.drops_mode not in self.VALID_DROP_MODES:
            raise ValueError(f"Unsupported Pinnodds REST drops mode: {drops_mode}")

    def _headers(self) -> dict[str, str]:
        return {
            "Accept": "application/json",
            "x-portal-apikey": self.api_key,
        }

    async def subscribe(self, sports: list, market_types: Optional[list] = None) -> list[int]:
        """Store local sport filters for REST polling."""
        resolved_sports = resolve_pinnodds_sports(sports)
        self._subscribed_sport_ids = set(resolved_sports)
        logger.info(
            "Polling Pinnodds REST sport_ids: %s (configured: %s, mode=%s)",
            resolved_sports,
            sports,
            self.mode,
        )
        return resolved_sports

    async def run(self, sports: list, market_types: Optional[list] = None):
        """Poll Pinnodds REST endpoints until stopped or the request budget is spent."""
        await self.subscribe(sports, market_types)
        self.running = True
        self.connected = True

        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30))
        try:
            while self.running:
                if self.request_count >= self.daily_request_budget:
                    logger.warning(
                        "Pinnodds REST request budget exhausted: %s/%s",
                        self.request_count,
                        self.daily_request_budget,
                    )
                    break

                await self._poll_once()

                if self.running:
                    await asyncio.sleep(self.poll_seconds)
        finally:
            await self.close()

    async def _poll_once(self) -> None:
        sport_ids = sorted(self._subscribed_sport_ids)
        if not sport_ids:
            return

        for sport_id in sport_ids:
            if not self.running or self.request_count >= self.daily_request_budget:
                return

            payload = await self._fetch_sport_payload(sport_id)
            if payload is not None:
                await self._process_rest_payload(payload)

    async def _fetch_sport_payload(self, sport_id: int) -> Optional[Dict[str, Any]]:
        if self.mode == "drops":
            endpoint = "api/drops"
            params = {
                "mode": self.drops_mode,
                "sport_id": sport_id,
                "min_drop_pct": self.min_drop_pct,
                "max_age_sec": self.max_age_seconds,
            }
            if self.markets:
                params["markets"] = self.markets
            if self.periods:
                params["periods"] = self.periods
            if self.limit is not None:
                params["limit"] = self.limit
        elif self.mode == "live":
            endpoint = "kit/v1/markets"
            params = {"sport_id": sport_id, "event_type": "live"}
            if self.use_since and sport_id in self._last_by_sport:
                params["since"] = self._last_by_sport[sport_id]
        else:
            endpoint = "kit/v1/prematch/fixtures"
            params = {"sport_id": sport_id}
            if self.use_since and sport_id in self._last_by_sport:
                params["since"] = self._last_by_sport[sport_id]

        return await self._request_json(endpoint, params)

    async def _request_json(
        self,
        endpoint: str,
        params: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        if self.session is None:
            raise RuntimeError("Pinnodds REST session is not connected")

        self._reset_budget_if_new_day()
        url = urljoin(self.base_url, endpoint)
        self.request_count += 1
        self.last_request_at = time.time()
        self._save_budget_state()

        try:
            async with self.session.get(url, params=params, headers=self._headers()) as response:
                self.last_http_response_at = time.time()
                if response.status == 429:
                    self.rate_limit_count += 1
                    retry_after = response.headers.get("Retry-After")
                    body = await response.text()
                    retry_after_seconds = self._parse_retry_after_seconds(retry_after)
                    if retry_after_seconds is not None:
                        self.retry_after_until = time.time() + retry_after_seconds
                    logger.warning(
                        "Pinnodds REST rate limited on %s: retry_after=%s body=%s",
                        endpoint,
                        retry_after,
                        body[:300],
                    )
                    if retry_after_seconds and self.running:
                        await asyncio.sleep(retry_after_seconds)
                    return None

                if response.status != 200:
                    self.rest_errors += 1
                    body = await response.text()
                    logger.error(
                        "Pinnodds REST returned HTTP %s on %s: %s",
                        response.status,
                        endpoint,
                        body[:500],
                    )
                    return None

                return await response.json()
        except Exception:
            self.rest_errors += 1
            logger.error("Pinnodds REST request failed for %s", endpoint, exc_info=True)
            return None

    async def _process_rest_payload(self, payload: Dict[str, Any]) -> None:
        """Adapt REST payloads and dispatch them through the normal feed callback."""
        self.payload_count += 1
        self._store_since_cursor(payload)

        if self.mode == "drops":
            items = payload.get("drops", [])
        else:
            items = payload.get("events", [])

        if not isinstance(items, list):
            logger.warning("Pinnodds REST payload had non-list items: %s", type(items).__name__)
            return

        dispatched = 0
        for item in items:
            if not self._validate_message(item):
                continue

            for message in self._adapt_to_pipeline_messages(item):
                source = message.get("source")
                if source == "pinnodds_sse_event":
                    message["source"] = "pinnodds_rest_event"
                elif source == "pinnodds_sse_drop":
                    message["source"] = "pinnodds_rest_drop"
                await self._dispatch_message(message)
                dispatched += 1

        if dispatched:
            self.last_message_at = time.time()

    def _store_since_cursor(self, payload: Dict[str, Any]) -> None:
        """Remember the per-sport ``last`` cursor returned by kit endpoints."""
        if self.mode not in {"live", "prematch"}:
            return

        last = payload.get("last")
        sport_id = self._coerce_int(payload.get("sport_id"))
        if last is None or sport_id is None:
            return

        self._last_by_sport[sport_id] = last

    @staticmethod
    def _utc_day() -> str:
        return datetime.now(timezone.utc).date().isoformat()

    def _reset_budget_if_new_day(self) -> None:
        today = self._utc_day()
        if today != self._budget_day:
            self._budget_day = today
            self.request_count = 0
            self._save_budget_state()

    def _load_budget_state(self) -> None:
        if self.budget_state_path is None or not self.budget_state_path.exists():
            return

        try:
            state = json.loads(self.budget_state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            logger.warning("Could not read Pinnodds REST budget state; starting fresh")
            return

        if state.get("day") != self._budget_day:
            return

        try:
            self.request_count = int(state.get("request_count", 0))
        except (TypeError, ValueError):
            self.request_count = 0

    def _save_budget_state(self) -> None:
        if self.budget_state_path is None:
            return

        try:
            self.budget_state_path.parent.mkdir(parents=True, exist_ok=True)
            self.budget_state_path.write_text(
                json.dumps(
                    {
                        "day": self._budget_day,
                        "request_count": self.request_count,
                    },
                    indent=2,
                    sort_keys=True,
                ),
                encoding="utf-8",
            )
        except OSError:
            logger.warning("Could not persist Pinnodds REST budget state", exc_info=True)

    @staticmethod
    def _parse_retry_after_seconds(value: Optional[str]) -> Optional[float]:
        if value is None:
            return None
        try:
            seconds = float(value)
        except (TypeError, ValueError):
            return None
        return max(0.0, seconds)

    async def close(self):
        """Close REST polling gracefully and stop callbacks."""
        logger.info("Closing Pinnodds REST poller...")

        self.running = False
        self.connected = False

        if self.active_tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self.active_tasks, return_exceptions=True),
                    timeout=10.0,
                )
            except asyncio.TimeoutError:
                logger.warning("Cancelling remaining Pinnodds REST callback tasks")
                for task in list(self.active_tasks):
                    task.cancel()
                await asyncio.gather(*self.active_tasks, return_exceptions=True)

        if self.session is not None:
            await self.session.close()
            self.session = None

    def get_stats(self) -> Dict[str, Any]:
        stats = super().get_stats()
        stats.update(
            {
                "transport": "rest",
                "mode": self.mode,
                "drops_mode": self.drops_mode,
                "requests_made": self.request_count,
                "daily_request_budget": self.daily_request_budget,
                "payloads": self.payload_count,
                "rest_errors": self.rest_errors,
                "rate_limits": self.rate_limit_count,
                "last_request_at": self.last_request_at,
                "last_http_response_at": self.last_http_response_at,
                "retry_after_until": self.retry_after_until,
                "last_by_sport": dict(self._last_by_sport),
                "budget_day": self._budget_day,
                "budget_state_path": str(self.budget_state_path) if self.budget_state_path else None,
                "markets": self.markets,
                "periods": self.periods,
                "limit": self.limit,
                "use_since": self.use_since,
            }
        )
        return stats
