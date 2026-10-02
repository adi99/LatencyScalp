"""Local cache of Betfair exchange prices streamed from betfair-odds.com.

Docs: https://betfair-odds.com/docs

The strategy trades in-play only, so one WebSocket subscribes to the
``live`` feed alone, as the Pinnodds SSE stream carries live drops; there is
no REST polling. The strategy only reads the cache, so verification never
waits on the network. Books are trusted while the socket is connected and
delivering frames (the server pings every 30 s) and betfair-odds has not
flagged the feed stale.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Callable, Dict, Optional, Tuple

import websockets

from src.utils.logger import get_logger

logger = get_logger(__name__)

RowKey = Tuple[str, int, float]
# Errors a reconnect cannot fix: wrong key, no plan, or the plan lacks streaming.
LIVE_FEED = "live"
_FATAL_ERRORS = {
    "missing_key", "invalid_key", "no_betfair_plan", "tier_lacks_capability",
    "ws_addon_inactive",
}


def _row_key(row: Dict[str, Any]) -> RowKey:
    """Betfair runner identity: marketId + runnerId + handicap."""
    return (str(row.get("marketId")), int(row.get("runnerId") or 0),
            float(row.get("handicap") or 0))


def _parse_removed_row(text: str) -> Optional[RowKey]:
    parts = str(text).split()
    if len(parts) != 3:
        return None
    try:
        return parts[0], int(parts[1]), float(parts[2])
    except ValueError:
        return None


class BetfairOddsFeed:
    def __init__(
        self, *, api_key: str, ws_url: str, mode: str = "full",
        clock: Callable[[], float] = time.monotonic,
        connect: Optional[Callable[..., Any]] = None,
    ):
        self.api_key = api_key
        self.ws_url = ws_url
        self.feeds = [LIVE_FEED]
        # "full" updates carry whole events, team names included; "delta"
        # frames are smaller but carry only changed runner rows.
        self.mode = mode
        self.clock = clock
        self._connect = connect or websockets.connect
        self._events: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self._snapshotted: set = set()
        self._stale: Dict[str, bool] = {}
        self._connected = False
        self._alive_at: Optional[float] = None
        self._task: Optional[asyncio.Task] = None
        self.disabled: Optional[str] = None
        self.stats = {"frames": 0, "errors": 0, "reconnects": 0}

    # Cache reads --------------------------------------------------------

    def events(self, feed: str) -> Dict[str, Dict[str, Any]]:
        return self._events.get(feed, {})

    def feed_age_seconds(self, feed: str) -> Optional[float]:
        """Seconds since the socket carrying ``feed`` last proved alive.

        None until the feed's snapshot has arrived on the current connection
        and whenever the socket is down, so books are never trusted then.
        """
        if not self._connected or self._alive_at is None or feed not in self._snapshotted:
            return None
        return max(0.0, self.clock() - self._alive_at)

    def is_stale(self, feed: str) -> bool:
        return self._stale.get(feed, False)

    # Cache writes -------------------------------------------------------

    @staticmethod
    def _event_from_api(event: Dict[str, Any]) -> Dict[str, Any]:
        stored = {key: value for key, value in event.items() if key != "markets"}
        stored["rows"] = {_row_key(row): dict(row) for row in event.get("markets") or []}
        return stored

    def apply_frame(self, frame: Dict[str, Any]) -> None:
        """Apply one stream frame (snapshot, update, delta, or stale)."""
        self._alive_at = self.clock()
        kind = frame.get("type")
        feed = str(frame.get("feed") or LIVE_FEED)
        if feed != LIVE_FEED:
            return
        board = self._events.setdefault(feed, {})
        if kind == "stale":
            self._stale[feed] = True
            return
        if kind == "snapshot":
            # Snapshots arrive in 512 KB chunks; each chunk adds events.
            for event_id, event in (frame.get("liveMap") or {}).items():
                if isinstance(event, dict):
                    board[str(event_id)] = self._event_from_api(event)
            self._snapshotted.add(feed)
        elif kind == "update":
            for event_id, event in (frame.get("changed") or {}).items():
                if isinstance(event, dict):
                    board[str(event_id)] = self._event_from_api(event)
        elif kind == "delta":
            for event_id, change in (frame.get("events") or {}).items():
                self._apply_delta(board, str(event_id), change or {})
        else:
            return
        for event_id in frame.get("removed") or []:
            board.pop(str(event_id), None)
        self.stats["frames"] += 1
        self._stale[feed] = bool((frame.get("meta") or {}).get("stale", False))

    @staticmethod
    def _apply_delta(board: Dict[str, Dict[str, Any]], event_id: str, change: Dict[str, Any]) -> None:
        # An event first seen in a delta has rows but no team names, so it
        # cannot be matched until a snapshot or full update describes it.
        event = board.setdefault(event_id, {"rows": {}})
        for row in change.get("rows") or []:
            event["rows"][_row_key(row)] = dict(row)
        for text in change.get("removedRows") or []:
            key = _parse_removed_row(text)
            if key is not None:
                event["rows"].pop(key, None)
        for field in ("status", "suspendReason", "inPlay", "ts"):
            if field in change:
                event[field] = change[field]

    # Stream -------------------------------------------------------------

    def _fatal(self, code: Any) -> bool:
        if code in _FATAL_ERRORS:
            self.disabled = str(code)
            logger.critical(
                "betfair-odds stream disabled: %s (check BETFAIR_ODDS_API_KEY and plan)", code)
            return True
        return False

    async def stream_once(self) -> None:
        """Run one WebSocket session until it closes or errors."""
        async with self._connect(self.ws_url, ping_interval=None) as socket:
            await socket.send(json.dumps({"action": "authenticate", "apiKey": self.api_key}))
            await socket.send(json.dumps(
                {"action": "subscribe", "feeds": self.feeds, "mode": self.mode}))
            # The new session resends every board; drop the old ones.
            for feed in self.feeds:
                self._events[feed] = {}
            self._snapshotted.clear()
            self._connected = True
            try:
                async for message in socket:
                    frame = json.loads(message)
                    if frame.get("type") == "ping":
                        self._alive_at = self.clock()
                        await socket.send(json.dumps({"action": "pong"}))
                    elif frame.get("type") == "error":
                        self.stats["errors"] += 1
                        if self._fatal(frame.get("code")):
                            return
                        logger.warning("betfair-odds stream error: %s", frame)
                    else:
                        self.apply_frame(frame)
            finally:
                self._connected = False

    async def _stream_loop(self) -> None:
        backoff = 1.0
        while self.disabled is None:
            try:
                await self.stream_once()
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.stats["errors"] += 1
                logger.warning("betfair-odds stream disconnected: %s", error)
            if self.disabled is not None:
                return
            self.stats["reconnects"] += 1
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30.0)

    async def start(self) -> None:
        self._task = asyncio.create_task(self._stream_loop())
        logger.info("betfair-odds stream started: %s feeds=%s mode=%s",
                    self.ws_url, self.feeds, self.mode)

    async def close(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self._connected = False

    def get_stats(self) -> Dict[str, Any]:
        return {
            **self.stats,
            "connected": self._connected,
            "disabled": self.disabled,
            "feeds": {feed: {"events": len(self.events(feed)),
                             "age_seconds": self.feed_age_seconds(feed),
                             "stale": self.is_stale(feed)} for feed in self.feeds},
        }
