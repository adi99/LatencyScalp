"""Which "Other" (sport 10) events are volleyball, from the live volleyball board.

Pinnodds files volleyball and handball under one sport, 10 "Other"; ids 14
(Volleyball) and 15 (Handball) are REST-only views of it
(https://pinnodds.com/llms-full.txt, Sport IDs). Drop alerts on the stream
carry ``sport_id`` 10 and ``sport`` "Other", so an alert alone cannot say
which of the two a game is.

``PinnoddsSportBoard`` keeps the event ids listed on the live board of one of
those views (``/kit/v1/markets?sport_id=14&event_type=live``). The SSE client
asks it whether a sport-10 event is volleyball. The board is refreshed on a
schedule and soon after an alert for an event it does not know, since a game
that has just gone in-play may be missing from the last refresh. An unknown
event is not volleyball, so its alerts are skipped rather than guessed.

Every refresh is one REST request on the plan, so the board runs only on plans
with per-second REST limits (Pro + SSE, Scale), never on Stream's 100 a day.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Dict, Optional

import aiohttp

from src.utils.logger import get_logger

logger = get_logger(__name__)

VOLLEYBALL_SPORT_ID = 14
OTHER_SPORT_ID = 10
# Plans whose REST allowance can carry the board's refreshes.
BOARD_PLANS = ("pro_sse", "scale")


class PinnoddsSportBoard:
    """Event ids on one sport's live Pinnodds board, refreshed in the background."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        budget: Any,
        *,
        sport_id: int = VOLLEYBALL_SPORT_ID,
        refresh_seconds: float = 60.0,
        min_refresh_gap_seconds: float = 10.0,
        retention_seconds: float = 6 * 3600.0,
        clock: Callable[[], float] = time.time,
        session: Optional[aiohttp.ClientSession] = None,
        errors: Optional[Any] = None,
    ):
        self._url = base_url.rstrip("/") + "/kit/v1/markets"
        self._api_key = api_key
        self._budget = budget
        self.sport_id = sport_id
        self.refresh_seconds = refresh_seconds
        self.min_refresh_gap_seconds = min_refresh_gap_seconds
        # Event ids never change sport, so an id stays known for a while after
        # it leaves the board (a withheld or partial response must not forget it).
        self.retention_seconds = retention_seconds
        self._clock = clock
        self._session = session
        self._owns_session = session is None
        self._errors = errors  # ProviderErrorLog shared with the stream
        self._seen_at: Dict[str, float] = {}
        self._last_refresh: Optional[float] = None
        self._wake = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self.stats = {"refreshes": 0, "failures": 0, "skipped_budget": 0,
                      "withheld": 0, "unknown_lookups": 0}

    def contains(self, event_id: Any) -> bool:
        """Whether the event has been on this board within the retention window."""
        seen = self._seen_at.get(str(event_id))
        return seen is not None and self._clock() - seen <= self.retention_seconds

    def note_unknown(self, event_id: Any) -> None:
        """An alert named an event the board does not list: refresh soon."""
        self.stats["unknown_lookups"] += 1
        self._wake.set()

    async def refresh(self) -> bool:
        """Fetch the live board once; True when it was read and applied."""
        self._last_refresh = self._clock()
        if not self._budget.try_acquire():
            self.stats["skipped_budget"] += 1
            return False
        try:
            if self._session is None:
                self._session = aiohttp.ClientSession()
            async with self._session.get(
                self._url, params={"sport_id": self.sport_id, "event_type": "live"},
                headers={"x-api-key": self._api_key, "x-portal-apikey": self._api_key},
                timeout=aiohttp.ClientTimeout(total=10),
            ) as response:
                if response.status != 200:
                    if self._errors is not None:
                        self._errors.record("volleyball_board", response.status)
                    raise ValueError(f"HTTP {response.status}")
                # A stale board is withheld as an empty list: not evidence that
                # the games ended, so keep what is known.
                if response.headers.get("X-Data-Status") != "fresh":
                    self.stats["withheld"] += 1
                    return False
                payload = await response.json(content_type=None)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self.stats["failures"] += 1
            logger.warning("Pinnodds sport %s board unavailable: %s", self.sport_id, error)
            return False
        if self._errors is not None:
            self._errors.clear("volleyball_board")
        events = payload.get("events") if isinstance(payload, dict) else None
        if not isinstance(events, list):
            self.stats["failures"] += 1
            return False
        now = self._clock()
        for event in events:
            if not isinstance(event, dict) or event.get("special") or event.get("special_category"):
                continue
            event_id = event.get("event_id", event.get("id"))
            if event_id is not None and not isinstance(event_id, bool):
                self._seen_at[str(event_id)] = now
        self._seen_at = {key: seen for key, seen in self._seen_at.items()
                         if now - seen <= self.retention_seconds}
        self.stats["refreshes"] += 1
        return True

    async def run(self) -> None:
        """Refresh on the schedule, and early when an unknown event was seen."""
        while True:
            await self.refresh()
            self._wake.clear()
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=self.refresh_seconds)
            except asyncio.TimeoutError:
                continue
            # Woken by an unknown event: keep refreshes at least this far apart.
            since = self._clock() - (self._last_refresh or 0)
            if since < self.min_refresh_gap_seconds:
                await asyncio.sleep(self.min_refresh_gap_seconds - since)

    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self.run())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    def status(self) -> Dict[str, Any]:
        last = self._last_refresh
        return {
            "sport_id": self.sport_id,
            "events_known": sum(1 for key in self._seen_at if self.contains(key)),
            "last_refresh_age_seconds": None if last is None else max(0.0, self._clock() - last),
            **self.stats,
        }


def resolve_other_sport(sport_id: Any, event_id: Any, board: Optional[PinnoddsSportBoard]) -> Any:
    """Turn a sport-10 event on the volleyball board into 14; anything else is unchanged."""
    if sport_id != OTHER_SPORT_ID or board is None or event_id is None:
        return sport_id
    if board.contains(event_id):
        return board.sport_id
    board.note_unknown(event_id)
    return sport_id


def board_runs_on(plan: str) -> bool:
    return plan in BOARD_PLANS
