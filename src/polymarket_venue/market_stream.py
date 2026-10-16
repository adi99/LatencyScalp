"""Polymarket market-channel WebSocket and local order books.

https://docs.polymarket.com/market-data/realtime-data

The market channel needs no credentials. After subscribing to asset IDs the
server sends a ``book`` snapshot per asset, then ``price_change`` events whose
``size`` is the new total at that price level (0 removes it), and a
``last_trade_price`` event for every public trade. The client must
send the text frame ``PING`` every 10 seconds. Books are only trusted between
a snapshot and the next disconnect.

The channel has no sequence numbers, so a missed update cannot be seen as
a gap. Instead every ``price_change`` carries the exchange's ``best_bid`` and
``best_ask`` after the change; a local book whose top disagrees has missed
something. It is marked unready (no entries, no fresh exit prices) and
resubscribed for a new snapshot; if none arrives the connection is rebuilt.
Keep-alive ``PONG`` frames are not book data and never renew freshness.

The subscription sets ``custom_feature_enabled``, which adds
``best_bid_ask``, ``new_market`` and ``market_resolved`` events. Market events
go to ``on_market_event`` listeners: a resolution books held positions
without waiting for the settlement sweep, and a new sports game refreshes the
catalog early. ``best_bid_ask`` is not used for the desync check because its
order relative to ``price_change`` is not documented.

Each outcome is subscribed until its game is over (start plus
``max_game_hours``), then unsubscribed, unless ``held_assets`` reports a
position or open order on it. Without this the subscription only grows and,
once full, silently refuses new games.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Mapping, Optional, Set, Union

from src.utils.logger import get_logger
from src.venues.base import BookTop

logger = get_logger(__name__)

DEFAULT_MARKET_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
PING_INTERVAL_SECONDS = 10
# How often finished games are unsubscribed.
PRUNE_INTERVAL_SECONDS = 60
# A resubscribed book that has not delivered a snapshot by then forces a reconnect.
RESYNC_TIMEOUT_SECONDS = 10
# Prices from the exchange and the local book agree within this.
PRICE_TOLERANCE = 1e-9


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
        # Called with an asset ID whose book disagrees with the exchange's top.
        self.desync_listeners: List[Callable[[str], Any]] = []
        # Called with each new_market / market_resolved message.
        self.market_event_listeners: List[Callable[[Mapping[str, Any]], Any]] = []
        self.desync_count = 0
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

    def on_market_event(self, callback: Callable[[Mapping[str, Any]], Any]) -> None:
        self.market_event_listeners.append(callback)

    def on_desync(self, callback: Callable[[str], Any]) -> None:
        self.desync_listeners.append(callback)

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
            # The exchange's top of book after each asset's last change.
            expected: Dict[str, tuple] = {}
            for change in message.get("price_changes") or ():
                asset_id = str(change.get("asset_id") or "")
                price, size = _level(change.get("price")), _level(change.get("size"))
                # A delta before the snapshot cannot be placed in a book.
                if asset_id not in self.ready or price is None or size is None:
                    continue
                expected[asset_id] = (change.get("best_bid"), change.get("best_ask"))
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
                if not self._top_matches(asset_id, *expected.get(asset_id, (None, None))):
                    self._desync(asset_id)
                self._notify(asset_id)
        elif kind == "last_trade_price":
            for callback in self.trade_listeners:
                try:
                    callback(message)
                except Exception:
                    logger.exception("Polymarket trade listener failed")
        elif kind in ("new_market", "market_resolved"):
            for callback in self.market_event_listeners:
                try:
                    callback(message)
                except Exception:
                    logger.exception("Polymarket market event listener failed")
        elif kind == "tick_size_change":
            tick = _level(message.get("new_tick_size"))
            if tick and message.get("asset_id"):
                self.tick_size[str(message["asset_id"])] = tick

    def _top_matches(self, asset_id: str, best_bid: Any, best_ask: Any) -> bool:
        """Whether the local top agrees with the exchange's reported one.

        A side the exchange did not report is not checked. A reported price
        outside (0, 1) means that side is empty.
        """
        for reported, levels, best in ((best_bid, self.bids.get(asset_id), max),
                                        (best_ask, self.asks.get(asset_id), min)):
            if reported is None or reported == "":
                continue
            value = _level(reported)
            if value is None:
                continue
            local = best(levels) if levels else None
            if not 0 < value < 1:
                if local is not None:
                    return False
            elif local is None or abs(local - value) > PRICE_TOLERANCE:
                return False
        return True

    def _desync(self, asset_id: str) -> None:
        """The book missed an update: stop trusting it until a new snapshot."""
        self.ready.discard(asset_id)
        self.desync_count += 1
        logger.warning("Polymarket book %s disagrees with the exchange's best prices; resyncing", asset_id)
        for callback in self.desync_listeners:
            try:
                callback(asset_id)
            except Exception:
                logger.exception("Polymarket desync listener failed")

    def forget(self, asset_id: str) -> None:
        """Drop an unsubscribed outcome's book; it is no longer kept current."""
        for table in (self.bids, self.asks, self.updated_at, self.exchange_ts_ms):
            table.pop(asset_id, None)
        if asset_id in self.ready:
            self.ready.discard(asset_id)
            self._notify(asset_id)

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
        max_game_hours: float = 5.0,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        custom_features: bool = True,
    ):
        self.books = books or PolymarketBooks()
        self.url = url
        self.max_assets = max_assets
        self.max_game_hours = max_game_hours
        self.clock = clock
        self.custom_features = custom_features
        self.assets: Set[str] = set()
        # When each outcome's game is over; None keeps it until unsubscribed.
        self.expires_at: Dict[str, Optional[datetime]] = {}
        # Outcomes unsubscribed on this connection; their late frames are dropped.
        self._retired: Set[str] = set()
        # Asset IDs that must stay subscribed (positions, open orders). May be async.
        self.held_assets: Optional[Callable[[], Union[Set[str], Awaitable[Set[str]]]]] = None
        self.unsubscribed_assets = 0
        # Outcomes resubscribed after a desync, by monotonic request time.
        self._resyncs: Dict[str, float] = {}
        self.resyncs = 0
        self.books.on_desync(self._request_resync)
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
        self._prune_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="polymarket-market-stream")
        if self._prune_task is None:
            self._prune_task = asyncio.create_task(self._prune_loop(), name="polymarket-stream-prune")

    async def stop(self) -> None:
        for name in ("_prune_task", "_task"):
            task = getattr(self, name)
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                setattr(self, name, None)
        if self._ws is not None:
            await self._ws.close()
            self._ws = None
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def subscribe(self, asset_ids: Iterable[str], *, game_start: Optional[datetime] = None) -> List[str]:
        """Add assets; returns the newly subscribed ones (capacity permitting).

        With ``game_start``, the assets are unsubscribed ``max_game_hours``
        after it (see ``prune``); a later ``game_start`` extends an existing
        subscription. Without it, new assets stay until unsubscribed.
        """
        expires = game_start + timedelta(hours=self.max_game_hours) if game_start is not None else None
        added = []
        for asset_id in asset_ids:
            if asset_id in self.assets:
                current = self.expires_at.get(asset_id)
                if expires is not None and current is not None and expires > current:
                    self.expires_at[asset_id] = expires
                continue
            if len(self.assets) >= self.max_assets:
                self.rejected_assets += 1
                continue
            self.assets.add(asset_id)
            self.expires_at[asset_id] = expires
            self._retired.discard(asset_id)
            added.append(asset_id)
        if added:
            self._has_assets.set()
        if added and self._ws is not None and self.connected:
            try:
                await self._ws.send_str(json.dumps({"assets_ids": added, "operation": "subscribe"}))
            except Exception:
                logger.warning("Polymarket subscribe failed; assets are resent on reconnect")
        return added

    def _subscription_frame(self) -> Dict[str, Any]:
        frame: Dict[str, Any] = {"assets_ids": sorted(self.assets), "type": "market"}
        if self.custom_features:
            frame["custom_feature_enabled"] = True
        return frame

    def expire(self, asset_ids: Iterable[str]) -> None:
        """Make outcomes due for unsubscription (e.g. their market resolved)."""
        now = self.clock()
        for asset_id in asset_ids:
            if asset_id in self.assets:
                self.expires_at[asset_id] = now

    async def unsubscribe(self, asset_ids: Iterable[str]) -> List[str]:
        """Stop streaming assets and drop their books; returns those removed."""
        removed = [asset_id for asset_id in dict.fromkeys(asset_ids) if asset_id in self.assets]
        for asset_id in removed:
            self.assets.discard(asset_id)
            self.expires_at.pop(asset_id, None)
            self._retired.add(asset_id)
            self.books.forget(asset_id)
        self.unsubscribed_assets += len(removed)
        if removed and self._ws is not None and self.connected:
            try:
                await self._ws.send_str(json.dumps({"assets_ids": removed, "operation": "unsubscribe"}))
            except Exception:
                # The next connection subscribes only current assets; until then
                # frames for removed assets are dropped in handle_text.
                logger.warning("Polymarket unsubscribe failed; removed assets are dropped locally")
        return removed

    async def prune(self, now: Optional[datetime] = None) -> List[str]:
        """Unsubscribe outcomes whose game is over and that nothing still holds.

        If the held check fails, it raises and nothing is unsubscribed: a
        position must never lose its book.
        """
        now = now or self.clock()
        expired = sorted(asset_id for asset_id in self.assets
                         if (expires := self.expires_at.get(asset_id)) is not None and expires <= now)
        if not expired:
            return []
        held: Set[str] = set()
        if self.held_assets is not None:
            result = self.held_assets()
            held = set(await result if inspect.isawaitable(result) else result)
        removed = await self.unsubscribe(asset_id for asset_id in expired if asset_id not in held)
        if removed:
            logger.info("Unsubscribed %d finished Polymarket outcome(s); %d remain", len(removed), len(self.assets))
        return removed

    async def _prune_loop(self) -> None:
        while True:
            await asyncio.sleep(PRUNE_INTERVAL_SECONDS)
            try:
                await self.prune()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Polymarket stream prune failed; keeping all subscriptions")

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
                    # This connection subscribes only current assets, each
                    # with a fresh snapshot.
                    self._retired.clear()
                    self._resyncs.clear()
                    delay = self._delay
                    await ws.send_str(json.dumps(self._subscription_frame()))
                    pinger = asyncio.create_task(self._keepalive(ws))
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

    async def _keepalive(self, ws) -> None:
        """Send the required PING; rebuild the connection if a resync stalls."""
        while True:
            await asyncio.sleep(PING_INTERVAL_SECONDS)
            await ws.send_str("PING")
            if self._stalled_resyncs():
                logger.warning("Polymarket book resync got no snapshot; reconnecting the market stream")
                await ws.close()
                return

    def _stalled_resyncs(self) -> List[str]:
        now = time.monotonic()
        for asset_id in [a for a in self._resyncs if a in self.books.ready or a not in self.assets]:
            del self._resyncs[asset_id]
        return [a for a, requested in self._resyncs.items() if now - requested >= RESYNC_TIMEOUT_SECONDS]

    def _request_resync(self, asset_id: str) -> None:
        if asset_id not in self.assets or asset_id in self._resyncs:
            return
        self._resyncs[asset_id] = time.monotonic()
        self.resyncs += 1
        try:
            asyncio.get_running_loop().create_task(self._resubscribe(asset_id))
        except RuntimeError:
            pass  # no loop (tests); the next connection resubscribes it

    async def _resubscribe(self, asset_id: str) -> None:
        """Unsubscribe and subscribe again: the server answers with a new snapshot."""
        ws = self._ws
        if ws is None or not self.connected:
            return
        try:
            await ws.send_str(json.dumps({"assets_ids": [asset_id], "operation": "unsubscribe"}))
            await ws.send_str(json.dumps({"assets_ids": [asset_id], "operation": "subscribe"}))
        except Exception:
            logger.warning("Polymarket resubscribe for %s failed; reconnecting", asset_id)
            await ws.close()

    def handle_text(self, text: str) -> None:
        if text in ("PONG", "PING"):
            return  # keep-alive only: says nothing about the books
        self.books.note_alive()
        try:
            payload = json.loads(text)
        except ValueError:
            return
        for message in payload if isinstance(payload, list) else (payload,):
            if isinstance(message, Mapping):
                if self._retired:
                    message = self._without_retired(message)
                    if message is None:
                        continue
                self.books.apply(message)

    def _without_retired(self, message: Mapping[str, Any]) -> Optional[Mapping[str, Any]]:
        """Drop data for assets unsubscribed while the server may still send it."""
        if str(message.get("asset_id") or "") in self._retired:
            return None
        changes = message.get("price_changes")
        if changes:
            kept = [change for change in changes
                    if not (isinstance(change, Mapping) and str(change.get("asset_id") or "") in self._retired)]
            if not kept:
                return None
            if len(kept) != len(changes):
                return {**message, "price_changes": kept}
        return message
