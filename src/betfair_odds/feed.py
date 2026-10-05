"""Local cache of Betfair exchange prices streamed from betfair-odds.com.

Docs: https://betfair-odds.com/docs

The strategy trades in-play only, so one WebSocket subscribes to the
``live`` feed alone, as the Pinnodds SSE stream carries live drops; there is
no REST polling. The strategy only reads the cache, so verification never
waits on the network. Books are trusted while the socket is connected and
delivering frames (the server pings every 30 s) and betfair-odds has not
flagged the feed stale. Individual runner source-update ages are checked
separately by the verifier; socket activity does not refresh quote ages.
"""

from __future__ import annotations

import asyncio
import json
import math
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
        self, *, api_key: str, ws_url: str, mode: str = "delta",
        max_message_bytes: int = 8 * 1024 * 1024,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        connect: Optional[Callable[..., Any]] = None,
    ):
        if type(max_message_bytes) is not int or not 0 < max_message_bytes <= 64 * 1024 * 1024:
            raise ValueError("max_message_bytes must be an integer between 1 and 67108864")
        self.max_message_bytes = max_message_bytes
        self.api_key = api_key
        self.ws_url = ws_url
        self.feeds = [LIVE_FEED]
        # "full" updates carry whole events, team names included; "delta"
        # frames carry changed runner rows and head/new identity updates.
        self.mode = mode
        self.clock = clock
        self.wall_clock = wall_clock
        self._connect = connect or websockets.connect
        self._events: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self._quote_times: Dict[str, Dict[str, Dict[RowKey, float]]] = {}
        self._pending_snapshots: Dict[str, tuple[dict, dict]] = {}
        self._snapshotted: set = set()
        self._stale: Dict[str, bool] = {}
        self._connected = False
        self._alive_at: Optional[float] = None
        self._task: Optional[asyncio.Task] = None
        self.disabled: Optional[str] = None
        self._suspension_callback = None
        self._notification_tasks: set = set()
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

    def observation_age_seconds(self, feed: str, event_id: str, rows) -> Optional[float]:
        """Age of the oldest runner observation in the selected market.

        Receipt time is measured locally: this does not assert an upstream
        source timestamp. Heartbeats and unrelated rows never refresh it.
        """
        if self.feed_age_seconds(feed) is None or not rows:
            return None
        times = self._quote_times.get(feed, {}).get(event_id, {})
        stamps = [times.get(_row_key(row)) for row in rows]
        if any(stamp is None for stamp in stamps):
            return None
        return max(0.0, self.clock() - min(stamps))

    def quote_age_seconds(self, feed: str, event_id: str, rows) -> Optional[float]:
        """Age of the oldest evidenced price update; unknown is never fresh."""
        if self.feed_age_seconds(feed) is None or not rows:
            return None
        times = self.events(feed).get(event_id, {}).get("_source_times", {})
        stamps = [times.get(_row_key(row)) for row in rows]
        if any(stamp is None for stamp in stamps):
            return None
        return max(0.0, self.clock() - min(stamps))

    def _record_source_times(self, event: dict, previous: dict, change: dict) -> None:
        # ts describes a changed market, not every row retransmitted in full mode.
        identity = ("team1", "team2", "sport", "openTimestamp")
        if any(previous.get(field) != event.get(field) for field in identity):
            previous = {}
        old_rows = previous.get("rows", {})
        rows = event["rows"]
        fields = ("backOdds", "layOdds")
        changed = {key for key, row in rows.items()
                   if key not in old_rows or any(row.get(f) != old_rows[key].get(f) for f in fields)}
        times = {key: stamp for key, stamp in previous.get("_source_times", {}).items()
                 if key in rows and key not in changed}
        affected = {key[0] for key, row in rows.items() if old_rows.get(key) != row}
        affected.update(key[0] for key in old_rows if key not in rows)
        explicit = change.get("marketId")
        targets = {str(explicit)} if explicit is not None else affected
        try:
            raw = change.get("ts")
            timestamp = float(raw) / 1000
            age = self.wall_clock() - timestamp
            valid = not isinstance(raw, bool) and math.isfinite(age) and timestamp > 0 and age >= 0
        except (TypeError, ValueError, OverflowError):
            valid = False
        if valid and len(targets) == 1:
            stamp = self.clock() - age
            supplied = {_row_key(row) for row in change.get("rows", change.get("markets", []))}
            for key in changed:
                if key in supplied and key[0] in targets:
                    times[key] = stamp
        if times:
            event["_source_times"] = times
        else:
            event.pop("_source_times", None)

    def _record_suspensions(self, event: dict, previous: dict, change: dict, feed: str, event_id: str) -> None:
        """Capture the first timestamped SUSPENDED transition per market."""
        identity = ("team1", "team2", "sport", "openTimestamp")
        if any(previous.get(field) != event.get(field) for field in identity):
            previous = {}
        status = event.get("_market_status", {})
        incidents = {market: dict(incident) for market, incident in
                     previous.get("_market_suspensions", {}).items()
                     if status.get(market) == "SUSPENDED"}
        try:
            raw = change.get("ts")
            published = float(raw) / 1000
            valid = (not isinstance(raw, bool) and math.isfinite(published)
                     and 0 < published <= self.wall_clock())
        except (TypeError, ValueError, OverflowError):
            valid = False
        for market, state in status.items():
            if (state == "SUSPENDED" and market not in incidents
                    and previous.get("_market_status", {}).get(market) != "SUSPENDED"
                    and change.get("status") == "SUSPENDED" and valid):
                incidents[market] = {"published_at": published,
                                     "observed_at": self.clock(),
                                     "reason": change.get("suspendReason")}
                if self._suspension_callback is not None:
                    task = asyncio.create_task(self._notify_suspension(feed, event_id, market))
                    self._notification_tasks.add(task)
                    task.add_done_callback(self._notification_tasks.discard)
        if incidents:
            event["_market_suspensions"] = incidents
        else:
            event.pop("_market_suspensions", None)

    def on_suspension(self, callback) -> None:
        self._suspension_callback = callback

    async def _notify_suspension(self, feed: str, event_id: str, market_id: str) -> None:
        try:
            await self._suspension_callback(feed, event_id, market_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Betfair suspension callback failed")

    def is_stale(self, feed: str) -> bool:
        return self._stale.get(feed, False)

    # Cache writes -------------------------------------------------------

    @staticmethod
    def _event_from_api(event: Dict[str, Any], previous: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        stored = {key: value for key, value in event.items() if key != "markets"}
        stored.pop("_source_times", None)
        stored.pop("_market_suspensions", None)
        stored["rows"] = {_row_key(row): dict(row) for row in event.get("markets") or []}
        previous = previous or {}
        present = {key[0] for key in stored["rows"]}
        stored["_market_status"] = {key: value for key, value in previous.get("_market_status", {}).items() if key in present}
        if previous.get("_unscoped_market_status"):
            stored["_unscoped_market_status"] = previous["_unscoped_market_status"]
        changed = {key[0] for key, row in stored["rows"].items()
                   if previous.get("rows", {}).get(key) != row}
        changed.update(key[0] for key in previous.get("rows", {}) if key not in stored["rows"])
        BetfairOddsFeed._update_market_status(stored, event, changed)
        return stored

    @staticmethod
    def _update_market_status(event: dict, change: dict, affected: set) -> None:
        status = change.get("status")
        if status is None:
            return  # A resync isn't evidence that a suspended market reopened.
        status = str(status).upper()
        explicit = change.get("marketId")
        targets = {str(explicit)} if explicit is not None else affected
        if len(targets) == 1:
            event.setdefault("_market_status", {})[next(iter(targets))] = status
        elif status != "OPEN":
            # Whole-event frames don't always identify which market changed.
            # Preserve uncertainty rather than applying its status to all markets.
            event["_unscoped_market_status"] = status

    def apply_frame(self, frame: Dict[str, Any]) -> None:
        """Apply one stream frame (snapshot, update, delta, or stale)."""
        self._alive_at = self.clock()
        kind = frame.get("type")
        feed = str(frame.get("feed") or LIVE_FEED)
        if feed != LIVE_FEED:
            return
        board = self._events.setdefault(feed, {})
        quote_times = self._quote_times.setdefault(feed, {})
        if kind == "stale":
            self._stale[feed] = True
            return
        if kind == "snapshot":
            # Never expose a partial candidate set, including during re-sync.
            self._snapshotted.discard(feed)
            if "final" not in frame or feed not in self._pending_snapshots:
                self._pending_snapshots[feed] = ({}, {})
            board, quote_times = self._pending_snapshots[feed]
            for event_id, event in (frame.get("liveMap") or {}).items():
                if isinstance(event, dict):
                    board[str(event_id)] = self._event_from_api(event)
                    quote_times[str(event_id)] = {key: self.clock() for key in board[str(event_id)]["rows"]}
            if frame.get("final", True) is True:
                # One synchronous swap publishes rows and their original receipt
                # times together; old events absent from this snapshot disappear.
                self._events[feed], self._quote_times[feed] = board, quote_times
                self._pending_snapshots.pop(feed, None)
                self._snapshotted.add(feed)
        elif feed in self._pending_snapshots and kind in {"update", "delta"}:
            # The protocol sends updates after the snapshot. Reconnect rather
            # than silently dropping or misordering an interleaved update.
            raise ConnectionError("Betfair update arrived before snapshot completion")
        elif kind == "update":
            for event_id, event in (frame.get("changed") or {}).items():
                if isinstance(event, dict):
                    previous = board.get(str(event_id), {})
                    board[str(event_id)] = self._event_from_api(event, previous)
                    self._record_source_times(board[str(event_id)], previous, event)
                    self._record_suspensions(board[str(event_id)], previous, event, feed, str(event_id))
                    quote_times[str(event_id)] = {key: self.clock() for key in board[str(event_id)]["rows"]}
        elif kind == "delta":
            for event_id, change in (frame.get("events") or {}).items():
                previous = board.get(str(event_id), {})
                previous = {**previous, "rows": dict(previous.get("rows", {})),
                            "_market_status": dict(previous.get("_market_status", {}))}
                incident_previous = previous if (change or {}).get("new") is not True else {}
                if (change or {}).get("new") is True or "head" in (change or {}):
                    previous = {}
                self._apply_delta(board, str(event_id), change or {})
                self._record_source_times(board[str(event_id)], previous, change or {})
                self._record_suspensions(board[str(event_id)], incident_previous, change or {}, feed, str(event_id))
                if (change or {}).get("new") is True:
                    quote_times[str(event_id)] = {}
                times = quote_times.setdefault(str(event_id), {})
                for row in (change or {}).get("rows") or []:
                    times[_row_key(row)] = self.clock()
                for key in list(times):
                    if key not in board[str(event_id)]["rows"]:
                        times.pop(key)
        else:
            return
        for event_id in frame.get("removed") or []:
            board.pop(str(event_id), None)
            quote_times.pop(str(event_id), None)
        self.stats["frames"] += 1
        self._stale[feed] = bool((frame.get("meta") or {}).get("stale", False))

    @staticmethod
    def _apply_delta(board: Dict[str, Dict[str, Any]], event_id: str, change: Dict[str, Any]) -> None:
        if change.get("new") is True:
            board[event_id] = {"rows": {}}
        event = board.setdefault(event_id, {"rows": {}})
        if "head" in change:
            # Replace identity metadata, retaining only rows and stream state.
            # Omitted head fields must not survive from the previous identity.
            head = change["head"] or {}
            event = {**{key: event[key] for key in
                        ("status", "suspendReason", "inPlay", "ts", "batch", "_market_status", "_unscoped_market_status") if key in event},
                     **{key: value for key, value in head.items() if key not in {"rows", "markets"}},
                     "rows": event["rows"]}
            board[event_id] = event
        for row in change.get("rows") or []:
            event["rows"][_row_key(row)] = dict(row)
        for text in change.get("removedRows") or []:
            key = _parse_removed_row(text)
            if key is not None:
                event["rows"].pop(key, None)
        affected = {str(row["marketId"]) for row in change.get("rows") or [] if row.get("marketId") is not None}
        affected.update(key[0] for text in change.get("removedRows") or []
                        if (key := _parse_removed_row(text)) is not None)
        BetfairOddsFeed._update_market_status(event, change, affected)
        present = {key[0] for key in event["rows"]}
        if "_market_status" in event:
            event["_market_status"] = {key: value for key, value in event["_market_status"].items() if key in present}
        for field in ("status", "suspendReason", "inPlay", "ts", "batch"):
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
        async with self._connect(self.ws_url, ping_interval=None, max_size=self.max_message_bytes) as socket:
            await socket.send(json.dumps({"action": "authenticate", "apiKey": self.api_key}))
            await socket.send(json.dumps(
                {"action": "subscribe", "feeds": self.feeds, "mode": self.mode}))
            # The new session resends every board; drop the old ones.
            for feed in self.feeds:
                self._events[feed] = {}
                self._quote_times[feed] = {}
            self._pending_snapshots.clear()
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
                self._pending_snapshots.clear()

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
        for task in list(self._notification_tasks):
            task.cancel()
        await asyncio.gather(*list(self._notification_tasks), return_exceptions=True)
        self._notification_tasks.clear()

    def get_stats(self) -> Dict[str, Any]:
        return {
            **self.stats,
            "connected": self._connected,
            "disabled": self.disabled,
            "feeds": {feed: {"events": len(self.events(feed)),
                             "age_seconds": self.feed_age_seconds(feed),
                             "stale": self.is_stale(feed)} for feed in self.feeds},
        }
