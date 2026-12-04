"""Opt-in comparison of raw Pinnodds moneyline moves and SSE drop receipts."""

import asyncio
import json
import time
from collections import OrderedDict
from urllib.parse import urlencode

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException

from src.utils.logger import get_logger

logger = get_logger(__name__)

PAIR_WINDOW_NS = 2_000_000_000
MAX_TRACKED = 10_000
_CHANNELS = {"ld": "ld", "live_delay": "ld", "dz": "dz", "danger_zone": "dz", "both": "both"}


class PinnoddsWSObserver:
    def __init__(self, api_key, sport_ids, on_pair):
        self._url = "wss://pinnodds.com/ws/feed?" + urlencode({"key": api_key})
        self._subscription = {
            "type": "subscribe", "streams": ["live"],
            "sport_ids": sport_ids, "live_only": True,
        }
        self._on_pair = on_pair
        self._books = OrderedDict()
        self._pending = {"websocket": OrderedDict(), "sse": OrderedDict()}
        self._seen_sse = OrderedDict()
        self._connected = False
        self.state = "connecting"
        self.reason = None

    @staticmethod
    def _store(cache, key, value):
        cache[key] = value
        cache.move_to_end(key)
        if len(cache) > MAX_TRACKED:
            cache.popitem(last=False)

    def observe_sse(self, drop_key, received_at, received_ns, alerted, teams=None):
        if not self._connected or drop_key is None:
            return
        event_id, outcome, before, after = drop_key
        if before is None or before <= after:
            return
        key = (event_id, outcome, round(before, 3), round(after, 3))
        if type(alerted) in (int, float, str):
            identity = (key, alerted)
            if identity in self._seen_sse:
                return
            self._store(self._seen_sse, identity, None)
        self._observe("sse", key, {"wall_time": received_at, "monotonic_ns": received_ns,
                                  "teams": teams})

    def _observe(self, source, key, receipt):
        current = self._pending[source]
        opposite = self._pending["sse" if source == "websocket" else "websocket"]
        now = receipt["monotonic_ns"]
        for cache in (current, opposite):
            while cache and now - next(iter(cache.values()))["monotonic_ns"] > PAIR_WINDOW_NS:
                cache.popitem(last=False)
        # Use the most recent unpaired receipt for this exact transition.
        other_receipt = opposite.pop(key, None)
        if other_receipt is None:
            self._store(current, key, receipt)
            return
        websocket, sse = (receipt, other_receipt) if source == "websocket" else (other_receipt, receipt)
        event_id, outcome, before, after = key
        self._on_pair({
            "event_id": event_id, "market_key": "s;0;m", "outcome": outcome,
            "from_price": before, "to_price": after,
            "websocket": websocket, "sse": sse,
            "websocket_lead_ms": (sse["monotonic_ns"] - websocket["monotonic_ns"]) / 1_000_000,
        })

    @staticmethod
    def _market_prices(market):
        prices = {}
        selections = market.get("prices")
        if not isinstance(selections, list) or market.get("status", "open") != "open":
            return prices
        for item in selections:
            if not isinstance(item, dict):
                continue
            side, price = item.get("designation"), item.get("price")
            # Arcadia's raw price is American; SSE publishes decimal to 3 places.
            if side in ("home", "away", "draw") and type(price) is int and abs(price) >= 100:
                decimal = 1 + (price / 100 if price > 0 else -100 / price)
                prices[side] = round(decimal, 3)
        return prices

    def _record(self, record, channel, receipt=None):
        if not isinstance(record, dict) or type(record.get("id")) is not int:
            return
        event_id = str(record["id"])
        key = (event_id, channel)
        periods = record.get("periods")
        if isinstance(periods, list) and any(
            isinstance(period, dict) and period.get("period") == 0
            and period.get("status") in ("closed", "settled") for period in periods
        ):
            self._books.pop(key, None)
            return
        markets = record.get("markets")
        if not isinstance(markets, list):
            return
        for market in markets:
            if not isinstance(market, dict) or market.get("key") != "s;0;m":
                continue
            version = market.get("version")
            if type(version) is not int:
                continue
            previous_version, previous_prices = self._books.get(key, (-1, {}))
            if version < previous_version:
                continue
            if version == previous_version and market.get("status", "open") == "open":
                continue
            prices = self._market_prices(market)
            self._store(self._books, key, (version, prices))
            if receipt is not None:
                for side, price in prices.items():
                    old_price = previous_prices.get(side)
                    if old_price is not None and price < old_price:
                        self._observe("websocket", (event_id, side, old_price, price),
                                      {**receipt, "channel": channel, "market_version": version})

    def _handle_frame(self, frame, received_at, received_ns):
        if frame.get("type") == "snapshot" and frame.get("stream") == "live":
            events = frame.get("events")
            if not isinstance(events, list):
                return
            for record in events:
                if isinstance(record, dict):
                    channel = _CHANNELS.get(str(record.get("liveMode")))
                    if channel is None and frame.get("sport_id") not in (None, 1):
                        # The provider publishes only live_delay outside soccer.
                        channel = "ld"
                    if channel:
                        self._record(record, channel)
        elif frame.get("type") == "live":
            channel = str(frame.get("topic")).rsplit("/", 1)[-1]
            record = frame.get("rec")
            if channel not in ("ld", "dz", "both") or not isinstance(record, dict):
                return
            if frame.get("op") == "del":
                key = (str(record.get("id")), channel)
                self._books.pop(key, None)
            elif frame.get("op") in ("add", "upd"):
                self._record(record, channel, {
                    "wall_time": received_at, "monotonic_ns": received_ns,
                    "sport_id": frame.get("sport_id"), "published_ms": frame.get("ts"),
                    "provider_received_ms": frame.get("recv_ts"),
                })

    async def _listen(self, socket):
        await socket.send(json.dumps(self._subscription))
        self._connected = True
        self.state = "connected"
        while True:
            raw = await asyncio.wait_for(socket.recv(), timeout=75)
            received_ns, received_at = time.monotonic_ns(), time.time()
            try:
                frame = json.loads(raw)
            except (ValueError, UnicodeError):
                continue
            if not isinstance(frame, dict):
                continue
            if frame.get("type") == "ping":
                await socket.send('{"type":"pong"}')
            elif frame.get("type") == "error":
                logger.warning("Pinnodds WebSocket observer subscription rejected")
                self.reason = "Pinnodds rejected the subscription."
                return
            else:
                self._handle_frame(frame, received_at, received_ns)

    async def run(self):
        delay = 3
        while True:
            self.state, self.reason = "connecting", None
            started = time.monotonic()
            minimum_wait = 0
            try:
                async with connect(self._url, compression=None, ping_interval=None,
                                   max_size=8 * 1024 * 1024, close_timeout=3) as socket:
                    logger.info("Pinnodds WebSocket observer connected")
                    await self._listen(socket)
            except InvalidStatus as exc:
                status = exc.response.status_code
                logger.warning("Pinnodds WebSocket observer handshake returned HTTP %s", status)
                if status in (401, 403):
                    self.state = "stopped"
                    self.reason = f"Pinnodds denied WebSocket access (HTTP {status})."
                    return
                self.reason = f"WebSocket handshake failed (HTTP {status})."
                if status == 429:
                    retry_after = exc.response.headers.get("Retry-After", "")
                    minimum_wait = max(60, int(retry_after)) if retry_after.isdecimal() else 60
            except ConnectionClosed as exc:
                close = exc.rcvd
                if close and close.code == 1001 and close.reason == "evicted by newer connection":
                    logger.warning("Pinnodds WebSocket observer stopped after another consumer took its slot")
                    self.state, self.reason = "stopped", "Another consumer took the WebSocket slot."
                    return
                logger.warning("Pinnodds WebSocket observer disconnected (%s)", close.code if close else "no code")
                self.reason = "The WebSocket connection closed."
            except (OSError, TimeoutError, WebSocketException) as exc:
                logger.warning("Pinnodds WebSocket observer disconnected (%s)", type(exc).__name__)
                self.reason = "The WebSocket connection timed out or failed."
            except Exception as exc:
                logger.error("Pinnodds WebSocket observer stopped (%s)", type(exc).__name__)
                self.state, self.reason = "stopped", "The observer encountered an internal error."
                return
            finally:
                self._connected = False
                self._books.clear()
                for cache in self._pending.values():
                    cache.clear()
            if time.monotonic() - started >= 60:
                delay = 3
            self.state = "retrying"
            await asyncio.sleep(max(minimum_wait, delay))
            delay = min(delay * 2, 30)
