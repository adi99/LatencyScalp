"""Polymarket market-channel WebSocket and local order books.

https://docs.polymarket.com/market-data/realtime-data

The market channel needs no credentials. After subscribing to asset IDs the
server sends a ``book`` snapshot per asset, then ``price_change`` events whose
``size`` is the new total at that price level (0 removes it), and a
``last_trade_price`` event for every public trade. The client must
send the text frame ``PING`` every 10 seconds. Books are only trusted between
a snapshot and the next disconnect.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import defaultdict
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Set

from src.utils.logger import get_logger
from src.venues.base import BookTop

logger = get_logger(__name__)

DEFAULT_MARKET_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
PING_INTERVAL_SECONDS = 10


def _level(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number else None  # reject NaN


class PolymarketBooks:
    """Local books keyed by asset ID, in probability units."""

    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self.clock = clock
        self.bids: Dict[str, Dict[float, float]] = defaultdict(dict)
        self.asks: Dict[str, Dict[float, float]] = defaultdict(dict)
        self.ready: Set[str] = set()
        self.updated_at: Dict[str, float] = {}
        self.tick_size: Dict[str, float] = {}
        self.listeners: List[Callable[[str], Any]] = []
        self.trade_listeners: List[Callable[[Mapping[str, Any]], Any]] = []
        self.applied_updates = 0
        # Applied updates per asset, so observers can tell a new book from a
        # repeat; and the exchange's millisecond timestamp of the latest one.
        self.versions: Dict[str, int] = {}
        self.exchange_ts_ms: Dict[str, Any] = {}
        # Last frame of any kind on the live connection. Frames arrive in
        # order, so a later frame shows no update for a quiet book was missed.
        self.feed_alive_at: Optional[float] = None

    def on_update(self, callback: Callable[[str], Any]) -> None:
        self.listeners.append(callback)

    def on_trade(self, callback: Callable[[Mapping[str, Any]], Any]) -> None:
        """Called with each ``last_trade_price`` message (a public trade)."""
        self.trade_listeners.append(callback)

    def _notify(self, asset_id: str) -> None:
        self.applied_updates += 1
        self.versions[asset_id] = self.versions.get(asset_id, 0) + 1
        for callback in self.listeners:
            try:
                callback(asset_id)
            except Exception:
                logger.exception("Polymarket book listener failed")

    @staticmethod
    def _levels(raw: Any) -> Dict[float, float]:
        levels = {}
        for entry in raw or ():
            if not isinstance(entry, Mapping):
                continue
            price, size = _level(entry.get("price")), _level(entry.get("size"))
            if price is not None and size is not None and 0 < price < 1 and size > 0:
                levels[price] = size
        return levels

    def apply(self, message: Mapping[str, Any]) -> None:
        kind = message.get("event_type")
        if kind == "book":
            asset_id = str(message.get("asset_id") or "")
            if not asset_id:
                return
            self.bids[asset_id] = self._levels(message.get("bids"))
            self.asks[asset_id] = self._levels(message.get("asks"))
            self.ready.add(asset_id)
            self.updated_at[asset_id] = self.clock()
            self.exchange_ts_ms[asset_id] = message.get("timestamp")
            self._notify(asset_id)
        elif kind == "price_change":
            touched = []
            for change in message.get("price_changes") or ():
                asset_id = str(change.get("asset_id") or "")
                price, size = _level(change.get("price")), _level(change.get("size"))
                # A delta before the snapshot cannot be placed in a book.
                if asset_id not in self.ready or price is None or size is None:
                    continue
                book = self.bids[asset_id] if change.get("side") == "BUY" else self.asks[asset_id]
                if size <= 0:
                    book.pop(price, None)
                else:
                    book[price] = size
                self.updated_at[asset_id] = self.clock()
                if asset_id not in touched:
                    touched.append(asset_id)
            for asset_id in touched:
                self.exchange_ts_ms[asset_id] = message.get("timestamp")
                self._notify(asset_id)
        elif kind == "last_trade_price":
            for callback in self.trade_listeners:
                try:
                    callback(message)
                except Exception:
                    logger.exception("Polymarket trade listener failed")
        elif kind == "tick_size_change":
            tick = _level(message.get("new_tick_size"))
            if tick and message.get("asset_id"):
                self.tick_size[str(message["asset_id"])] = tick

    def note_alive(self) -> None:
        self.feed_alive_at = self.clock()

    def confirmed_age(self, asset_id: str) -> Optional[float]:
        """Seconds since the book was last known current (None if never)."""
        updated = self.updated_at.get(asset_id)
        if updated is None or asset_id not in self.ready:
            return None
        alive = self.feed_alive_at
        return max(0.0, self.clock() - (updated if alive is None else max(updated, alive)))

    def mark_unready(self) -> None:
        self.feed_alive_at = None
        assets = list(self.ready)
        self.ready.clear()
        for asset_id in assets:
            self._notify(asset_id)

    def top(self, asset_id: str) -> BookTop:
        bids, asks = self.bids.get(asset_id) or {}, self.asks.get(asset_id) or {}
        bid = max(bids) if bids else None
        ask = min(asks) if asks else None
        updated = self.updated_at.get(asset_id)
        return BookTop(
            bid=bid, ask=ask,
            bid_size=bids.get(bid, 0.0) if bid is not None else 0.0,
            ask_size=asks.get(ask, 0.0) if ask is not None else 0.0,
            ready=asset_id in self.ready,
            age_seconds=None if updated is None else max(0.0, self.clock() - updated),
        )


class PolymarketMarketStream:
    """Keeps one market-channel connection and resubscribes after reconnects."""

    def __init__(
        self,
        books: Optional[PolymarketBooks] = None,
        *,
        url: str = DEFAULT_MARKET_WS_URL,
        max_assets: int = 2000,
        session=None,
        reconnect_delay_seconds: float = 1.0,
        max_reconnect_delay_seconds: float = 30.0,
    ):
        self.books = books or PolymarketBooks()
        self.url = url
        self.max_assets = max_assets
        self.assets: Set[str] = set()
        self.rejected_assets = 0
        self.reconnects = 0
        self.connected = False
        self._session = session
        self._owns_session = session is None
        self._ws = None
        self._task: Optional[asyncio.Task] = None
        self._delay = reconnect_delay_seconds
        self._max_delay = max_reconnect_delay_seconds
        self._has_assets = asyncio.Event()

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="polymarket-market-stream")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._ws is not None:
            await self._ws.close()
            self._ws = None
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def subscribe(self, asset_ids: Iterable[str]) -> List[str]:
        """Add assets; returns the newly subscribed ones (capacity permitting)."""
        added = []
        for asset_id in asset_ids:
            if asset_id in self.assets:
                continue
            if len(self.assets) >= self.max_assets:
                self.rejected_assets += 1
                continue
            self.assets.add(asset_id)
            added.append(asset_id)
        if added:
            self._has_assets.set()
        if added and self._ws is not None and self.connected:
            try:
                await self._ws.send_str(json.dumps({"assets_ids": added, "operation": "subscribe"}))
            except Exception:
                logger.warning("Polymarket subscribe failed; assets are resent on reconnect")
        return added

    async def _run(self) -> None:
        import aiohttp

        delay = self._delay
        while True:
            # The server expects a non-empty initial subscription.
            await self._has_assets.wait()
            try:
                if self._session is None:
                    self._session = aiohttp.ClientSession()
                async with self._session.ws_connect(self.url, heartbeat=None, autoping=True) as ws:
                    self._ws = ws
                    self.connected = True
                    delay = self._delay
                    await ws.send_str(json.dumps({"assets_ids": sorted(self.assets), "type": "market"}))
                    pinger = asyncio.create_task(self._ping(ws))
                    try:
                        async for frame in ws:
                            if frame.type == aiohttp.WSMsgType.TEXT:
                                self.handle_text(frame.data)
                            elif frame.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                                break
                    finally:
                        pinger.cancel()
                        await asyncio.gather(pinger, return_exceptions=True)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning("Polymarket market stream error: %s", error)
            finally:
                self.connected = False
                self._ws = None
                self.books.mark_unready()
            self.reconnects += 1
            await asyncio.sleep(delay)
            delay = min(delay * 2, self._max_delay)

    @staticmethod
    async def _ping(ws) -> None:
        while True:
            await asyncio.sleep(PING_INTERVAL_SECONDS)
            await ws.send_str("PING")

    def handle_text(self, text: str) -> None:
        self.books.note_alive()
        if text in ("PONG", "PING"):
            return
        try:
            payload = json.loads(text)
        except ValueError:
            return
        for message in payload if isinstance(payload, list) else (payload,):
            if isinstance(message, Mapping):
                self.books.apply(message)
