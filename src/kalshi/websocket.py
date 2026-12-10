"""
Kalshi WebSocket client for real-time market data and account updates.

This implementation follows the official Kalshi WebSocket API v2 specification:
https://docs.kalshi.com/getting_started/quick_start_websockets

Key Features:
- Authenticated WebSocket connection with RSA-PSS or Ed25519 signature
- Real-time orderbook updates (snapshot + incremental deltas)
- Trade execution notifications
- Fill notifications for order executions
- Market lifecycle updates
- Subscription management for streaming market/account data

Connection:
- Production: wss://external-api-ws.kalshi.com/trade-api/ws/v2

Channels:
- Private (require authentication):
  * orderbook_delta: Incremental orderbook updates
  * fill: Order fill notifications
  * user_orders: Order status updates
  
- Public (market data, still require authenticated session):
  * ticker: Real-time ticker updates for all markets
  * trade: Trade execution feed
  * market_lifecycle_v2: Market status changes

Authentication:
- Headers required during WebSocket handshake:
  * KALSHI-ACCESS-KEY: API key ID
  * KALSHI-ACCESS-SIGNATURE: RSA-PSS or Ed25519 signature
  * KALSHI-ACCESS-TIMESTAMP: Unix timestamp in milliseconds

Message Format:
- Commands: {"id": int, "cmd": str, "params": dict}
- Responses: {"id": int, "type": str, "msg": dict}
- Errors: {"id": int, "type": "error", "msg": {"code": int, "msg": str}}

Keepalive:
- The websockets library automatically handles ping/pong frames
- No manual heartbeat implementation required
"""

import asyncio
import json
import time
import math
from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Callable, Optional, Dict, Any, List
import websockets

from .auth import KalshiAuth
from .subscriptions import SubscriptionState
from ..utils.logger import get_logger
from ..utils.provider_errors import ProviderErrorLog, explain_kalshi

logger = get_logger(__name__)


# Limit queued market data. Private events and command replies share the FIFO
# but can still enter it when market data fills the budget.
DISPATCH_QUEUE_SIZE = 1000
DISPATCH_YIELD_INTERVAL = 32
ORDERBOOK_MESSAGES = ('orderbook_snapshot', 'orderbook_delta')
PUBLIC_MESSAGES = (*ORDERBOOK_MESSAGES, 'trade', 'ticker')


@dataclass
class _DiscardedSequence:
    key: str
    first: int
    last: int
    contiguous: bool = True

    def append(self, seq: int) -> None:
        self.contiguous = self.contiguous and seq == self.last + 1
        self.last = seq


@dataclass
class _DispatchFrame:
    received_at: float
    data: Optional[dict]
    ticker: Optional[str] = None
    skipped: list[_DiscardedSequence] = field(default_factory=list)


class DispatchStats:
    """Receive-to-dispatch delay and backlog of one WebSocket stream.

    A message is stamped (monotonic) when the socket yields it and measured
    when its handler starts, so the delay is time spent queued behind earlier
    messages. Delays are kept for the most recent ``window`` messages.
    """

    def __init__(self, window: int = 1000):
        self.delays_ms = deque(maxlen=window)
        self.backlog = 0
        self.max_backlog = 0
        self.max_delay_ms = 0.0
        self.dispatched = 0
        self.dropped_market_messages = 0

    def note_received(self, backlog: int) -> None:
        self.backlog = backlog
        self.max_backlog = max(self.max_backlog, backlog)

    def note_dispatched(self, delay_ms: float, backlog: int) -> None:
        self.delays_ms.append(delay_ms)
        self.max_delay_ms = max(self.max_delay_ms, delay_ms)
        self.dispatched += 1
        self.backlog = backlog

    def snapshot(self) -> Dict[str, Any]:
        ordered = sorted(self.delays_ms)

        def percentile(q):
            return ordered[min(len(ordered) - 1, int(q * len(ordered)))] if ordered else 0.0

        return {
            'dispatched': self.dispatched,
            'dropped_market_messages': self.dropped_market_messages,
            'backlog': self.backlog,
            'max_backlog': self.max_backlog,
            'delay_p50_ms': percentile(.5),
            'delay_p95_ms': percentile(.95),
            'delay_p99_ms': percentile(.99),
            'max_delay_ms': self.max_delay_ms,
        }


class _PriceLevels(dict):
    """One side's {price: size}, with its highest price cached.

    Most deltas change a price other than the best, so best-price reads are
    O(1); removing the best level rescans the side once.
    """

    __slots__ = ('_best',)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._best = max(self, default=None)

    def best(self):
        return self._best

    def __setitem__(self, price, size):
        super().__setitem__(price, size)
        if self._best is None or price > self._best:
            self._best = price

    def __delitem__(self, price):
        super().__delitem__(price)
        if price == self._best:
            self._best = max(self, default=None)

    def pop(self, price, *default):
        result = super().pop(price, *default)
        if price == self._best:
            self._best = max(self, default=None)
        return result

    def _rescan(self):
        self._best = max(self, default=None)

    def update(self, *args, **kwargs):
        super().update(*args, **kwargs)
        self._rescan()

    def setdefault(self, price, default=None):
        result = super().setdefault(price, default)
        self._rescan()
        return result

    def popitem(self):
        result = super().popitem()
        self._rescan()
        return result

    def clear(self):
        super().clear()
        self._best = None


def _best_price(levels) -> Optional[float]:
    if isinstance(levels, _PriceLevels):
        return levels.best()
    return max(levels, default=None)


class KalshiWebSocket:
    """
    WebSocket client for real-time Kalshi data.
    
    Implements the Kalshi WebSocket API v2 with:
    - Authenticated connection with RSA-PSS or Ed25519 signatures
    - Subscription management for documented WebSocket channels
    - Local orderbook state management

    One connection per ``connect()``. Reconnecting, with exponential backoff,
    and replaying subscriptions belong to ``KalshiAsyncClient._stream_ws_loop``.
    
    Usage:
        ws = KalshiWebSocket(ws_url, key_id, private_key_path)
        ws.on_orderbook_update(handle_orderbook)
        await ws.connect()
        await ws.subscribe_orderbook(["MARKET-TICKER"])
        await ws.listen()
    """
    
    def __init__(self, ws_url: str, key_id: str, private_key_path: str):
        """
        Initialize Kalshi WebSocket client.
        
        Args:
            ws_url: WebSocket URL
                Production: wss://external-api-ws.kalshi.com/trade-api/ws/v2
            key_id: Kalshi API key ID
            private_key_path: Path to an RSA or Ed25519 private key file for signing
        """
        self.ws_url = ws_url
        self.auth = KalshiAuth(key_id, private_key_path)
        self.websocket = None
        self.running = False
        # The latest Kalshi failure per operation, explained for the dashboard.
        self.errors = ProviderErrorLog("kalshi")
        
        # Callbacks for different message types
        self.orderbook_callbacks = []
        self.trade_callbacks = []
        self.order_callbacks = []
        self.fill_callbacks = []
        self.market_callbacks = []
        self.disconnect_callbacks = []
        self.sequence_ack_callbacks = []
        self.book_overload_callbacks = []
        self.discarded_sequence_callbacks = []
        self.snapshot_rejected_callbacks = []
        # Outstanding get_snapshot commands on this connection, by request id.
        self.snapshot_requests: Dict[int, List[str]] = {}

        # Subscriptions tracking
        self.subscribed_tickers = set()
        self.channel_sids: Dict[str, int] = {}  # Maps channel name to subscription ID
        # Also follow public trades on orderbook markets (latency telemetry).
        self.trade_stream = False
        
        self.request_id = 1000
        self.subscriptions = SubscriptionState(self)
        self.dispatch_stats = DispatchStats()

    @property
    def desired_tickers(self):
        return self.subscriptions.desired.setdefault('orderbook_delta', set())

    @property
    def market_subscription_backlogged(self) -> bool:
        # Leave headroom for the next batch of snapshots and live updates.
        return self.dispatch_stats.backlog >= DISPATCH_QUEUE_SIZE // 2

    def on_orderbook_update(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for orderbook updates."""
        self.orderbook_callbacks.append(callback)
    
    def on_trade(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for trade updates."""
        self.trade_callbacks.append(callback)
    
    def on_order_update(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for order updates."""
        self.order_callbacks.append(callback)
    
    def on_fill(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for fill notifications."""
        self.fill_callbacks.append(callback)
    
    def on_market_update(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for market updates."""
        self.market_callbacks.append(callback)
    
    def on_sequence_ack(self, callback: Callable[[Dict[str, Any]], None]):
        """Register a callback for command acknowledgements that carry a seq."""
        self.sequence_ack_callbacks.append(callback)

    def on_book_overload(self, callback: Callable[[str], None]):
        """Register immediate invalidation when a book's queued updates are discarded."""
        self.book_overload_callbacks.append(callback)

    def on_discarded_sequence(self, callback: Callable[[_DiscardedSequence], None]):
        """Register sequence advancement for public frames shed locally."""
        self.discarded_sequence_callbacks.append(callback)

    def on_snapshot_rejected(self, callback: Callable[[List[str]], None]):
        """Register callback for get_snapshot commands Kalshi answered with an error."""
        self.snapshot_rejected_callbacks.append(callback)

    def on_disconnect(self, callback: Callable[[], None]):
        """Register callback run when a connection ends or is replaced."""
        self.disconnect_callbacks.append(callback)

    def _error_log(self) -> ProviderErrorLog:
        return self.errors

    def _notify_disconnect(self):
        """Tell listeners that data from the previous connection is no longer live."""
        self.snapshot_requests.clear()
        for callback in self.disconnect_callbacks:
            try:
                callback()
            except Exception as e:
                logger.error(f"Error in disconnect callback: {e}", exc_info=True)

    async def connect(self):
        """Establish WebSocket connection with authentication."""
        if self.websocket is not None:
            await self.close()
        self.subscriptions.reset_connection()
        self.dispatch_stats.note_received(0)
        try:
            # Generate authentication headers for WebSocket handshake
            auth_headers = self.auth.get_headers("GET", "/trade-api/ws/v2")
            
            # WebSocket connection parameters
            # The websockets library automatically handles ping/pong for keepalive
            connect_kwargs = {
                "ping_interval": 20,  # Send ping every 20 seconds
                "ping_timeout": 10,   # Wait 10 seconds for pong response
                "close_timeout": 3,  # Bound cleanup when the remote peer is unresponsive.
                "max_size": 10 * 1024 * 1024,  # 10MB max message size
                "additional_headers": auth_headers,
            }

            self.websocket = await websockets.connect(
                self.ws_url,
                **connect_kwargs
            )
            
            logger.info(f"Connected to Kalshi WebSocket: {self.ws_url}")
            self.running = True
            self.channel_sids.clear()
            self._error_log().clear("websocket")

        except Exception as e:
            # A refused handshake carries the HTTP status (401 for a bad key or signature).
            status = getattr(getattr(e, "response", None), "status_code", None)
            self._error_log().record("websocket", status if isinstance(status, int) else None,
                               detail=f"{type(e).__name__}: {e}")
            logger.error(f"Failed to connect to Kalshi WebSocket: {e}")
            raise
    
    async def subscribe_orderbook(self, tickers: List[str]):
        """
        Request orderbook updates; confirmation arrives through the listener.
        
        Per Kalshi docs: orderbook_delta is a private channel that requires authentication.
        The channel provides incremental orderbook updates after an initial snapshot.
        
        Args:
            tickers: List of market tickers to subscribe to
        """
        if not self.websocket:
            raise RuntimeError("WebSocket not connected")
        
        await self.subscriptions.desire('orderbook_delta', tickers)
        if self.trade_stream:
            await self._subscribe_trades(tickers)

    async def _subscribe_trades(self, tickers: List[str]):
        """Follow public trades on the same markets as the orderbook.

        https://docs.kalshi.com/websockets/public-trades
        """
        await self.subscriptions.desire('trade', tickers)

    async def request_orderbook_snapshot(self, tickers: List[str], sid: Optional[int] = None) -> bool:
        """
        Request fresh orderbook snapshots for existing subscriptions.

        Used after a sequence gap because orderbook deltas are incremental and
        cannot be safely applied once a message has been missed. Returns False
        when nothing was sent; a failed send raises. Completion is the snapshot
        itself, which the caller watches for.
        """
        if not self.websocket:
            logger.warning("WebSocket not connected; cannot request orderbook snapshot")
            return False

        orderbook_sid = sid or self.channel_sids.get("orderbook_delta")
        if not orderbook_sid:
            logger.warning("No orderbook_delta subscription sid available; cannot request snapshot")
            return False

        snapshot_msg = {
            "id": self._get_request_id(),
            "cmd": "update_subscription",
            "params": {
                "sids": [orderbook_sid],
                "market_tickers": tickers,
                "action": "get_snapshot"
            }
        }

        self.snapshot_requests[snapshot_msg["id"]] = list(tickers)
        try:
            await self.websocket.send(json.dumps(snapshot_msg))
        except BaseException:
            self.snapshot_requests.pop(snapshot_msg["id"], None)
            raise
        logger.info(f"Requested orderbook snapshot resync for {len(tickers)} markets")
        return True
    
    async def subscribe_orders(self):
        """Subscribe to authenticated user-order updates."""
        if not self.websocket:
            raise RuntimeError("WebSocket not connected")
        
        await self.subscriptions.desire('user_orders')
    
    async def subscribe_fills(self):
        """
        Subscribe to fill notifications for authenticated user.
        
        Per Kalshi docs: 'fill' is a private channel that provides
        real-time notifications when your orders are filled.
        """
        if not self.websocket:
            raise RuntimeError("WebSocket not connected")
        
        await self.subscriptions.desire('fill')
    
    async def subscribe_market_lifecycle(self):
        """Subscribe to activation, pause, close, determination, and settlement events."""
        if not self.websocket:
            raise RuntimeError("WebSocket not connected")
        await self.subscriptions.desire('market_lifecycle_v2')
    
    def _get_request_id(self) -> int:
        """Generate unique request ID."""
        self.request_id += 1
        return self.request_id
    
    async def unsubscribe(self, ticker: str):
        """Unsubscribe from a market."""
        await self.subscriptions.remove_market(ticker)
    
    async def listen(self):
        """
        Listen for WebSocket messages and dispatch to callbacks.
        
        The websockets library automatically handles ping/pong frames for keepalive,
        so no manual heartbeat implementation is required.
        """
        socket = self.websocket
        if socket is None:
            raise RuntimeError("WebSocket not connected")
        
        watchdog = asyncio.create_task(self.subscriptions.watch())
        queue: asyncio.Queue = asyncio.Queue()
        queued_books: dict[str, deque[_DispatchFrame]] = {}
        waiting_for_snapshot: set[str] = set()
        discarded: dict[str, _DiscardedSequence] = {}
        dispatcher = asyncio.create_task(self._dispatch_loop(queue, queued_books, socket))
        received = False
        read_in_batch = 0
        cancelled = False
        try:
            async for message in socket:
                if not received:
                    received = True
                    self._error_log().clear("websocket_stream")
                received_at = time.monotonic()
                try:
                    data = json.loads(message)
                except (json.JSONDecodeError, UnicodeDecodeError) as error:
                    logger.error("Failed to parse WebSocket message: %s", error)
                else:
                    if isinstance(data, dict) and data.get('type') != 'pong' and (
                        self.websocket is socket or data.get('type') not in PUBLIC_MESSAGES
                    ):
                        self._queue_message(
                            queue, queued_books, waiting_for_snapshot, discarded, received_at, data,
                        )
                read_in_batch += 1
                if read_in_batch == DISPATCH_YIELD_INTERVAL:
                    # recv() can return immediately when the transport is busy.
                    read_in_batch = 0
                    await asyncio.sleep(0)

        except asyncio.CancelledError:
            cancelled = True
            dispatcher.cancel()
            await asyncio.gather(dispatcher, return_exceptions=True)
            raise
        finally:
            # Mark market data unusable before draining. Buffered private
            # order and fill messages still need to reach their handlers.
            retired = self._retire_socket(socket)
            if retired and not cancelled:
                code = getattr(socket, "close_code", None)
                reason = getattr(socket, "close_reason", None)
                stats = self.dispatch_stats.snapshot()
                detail = (f"Stream closed (code {code}"
                          f"{f', reason {reason!r}' if reason else ''}, {queue.qsize()} messages queued, "
                          f"dispatch p95 {stats['delay_p95_ms']:.1f} ms)")
                self._error_log().record("websocket_stream", None, detail=detail)
                logger.warning("Kalshi WebSocket %s", detail)
            watchdog.cancel()
            await asyncio.gather(watchdog, return_exceptions=True)
            try:
                if not dispatcher.done():
                    queue.put_nowait(None)
                    await dispatcher
            finally:
                if retired:
                    await socket.close()

    @staticmethod
    def _note_discarded_book(
        spans: dict[str, _DiscardedSequence], ticker: str, data: dict,
    ) -> None:
        seq = KalshiOrderbookManager._get_seq(data)
        if seq is None:
            return
        try:
            key = f"sid:{int(data['sid'])}"
        except (KeyError, TypeError, ValueError):
            key = ticker
        span = spans.get(key)
        if span is None:
            spans[key] = _DiscardedSequence(key, seq, seq)
        else:
            span.append(seq)

    def _queue_message(
        self, queue: asyncio.Queue, queued_books: dict[str, deque[_DispatchFrame]],
        waiting_for_snapshot: set[str], discarded: dict[str, _DiscardedSequence],
        received_at: float, data: dict,
    ) -> None:
        kind = data.get('type')
        ticker = KalshiOrderbookManager._get_ticker(data) if kind in ORDERBOOK_MESSAGES else None
        full = queue.qsize() >= DISPATCH_QUEUE_SIZE
        if ticker is not None and (full or (kind == 'orderbook_delta' and ticker in waiting_for_snapshot)):
            if ticker not in waiting_for_snapshot:
                waiting_for_snapshot.add(ticker)
                for frame in queued_books.pop(ticker, ()):
                    # Preserve the skipped sequence in place, so other books
                    # on the same subscription keep their wire ordering.
                    spans = {}
                    self._note_discarded_book(spans, ticker, frame.data)
                    frame.skipped.extend(spans.values())
                    frame.data = None
                    self.dispatch_stats.dropped_market_messages += 1
                for callback in self.book_overload_callbacks:
                    try:
                        callback(ticker)
                    except Exception:
                        logger.exception("Orderbook overload callback failed for %s", ticker)
            self._note_discarded_book(discarded, ticker, data)
            self.dispatch_stats.dropped_market_messages += 1
            return
        if full and kind in ('trade', 'ticker'):
            self.dispatch_stats.dropped_market_messages += 1
            return
        if kind == 'orderbook_snapshot' and ticker is not None:
            waiting_for_snapshot.discard(ticker)
        frame = _DispatchFrame(received_at, data, ticker, list(discarded.values()))
        discarded.clear()
        if ticker is not None:
            queued_books.setdefault(ticker, deque()).append(frame)
        queue.put_nowait(frame)
        self.dispatch_stats.note_received(queue.qsize())

    async def _dispatch_loop(
        self, queue: asyncio.Queue, queued_books: dict[str, deque[_DispatchFrame]], socket,
    ) -> None:
        """Handle received messages in order, measuring how long each waited."""
        dispatched_in_batch = 0
        while True:
            item = await queue.get()
            if item is None:
                self.dispatch_stats.backlog = 0
                return
            if item.data is not None and item.ticker is not None:
                frames = queued_books[item.ticker]
                frames.popleft()
                if not frames:
                    del queued_books[item.ticker]
            self.dispatch_stats.note_dispatched(
                (time.monotonic() - item.received_at) * 1000, queue.qsize())
            if self.websocket is socket:
                for span in item.skipped:
                    for callback in self.discarded_sequence_callbacks:
                        try:
                            callback(span)
                        except Exception:
                            logger.exception("Discarded sequence callback failed for %s", span.key)
            try:
                if item.data is not None:
                    await self._handle_message(item.data)
            except Exception as e:
                logger.error(f"Error handling message: {e}", exc_info=True)
            dispatched_in_batch += 1
            if dispatched_in_batch == DISPATCH_YIELD_INTERVAL:
                # A populated queue and synchronous handlers can otherwise
                # monopolize the event loop during a burst of book updates.
                dispatched_in_batch = 0
                await asyncio.sleep(0)

    async def _handle_message(self, data: Dict[str, Any]):
        """
        Handle incoming WebSocket message.
        
        Per Kalshi docs, messages have this structure:
        - type: Message type (orderbook_snapshot, orderbook_delta, trade, fill, error, etc.)
        - id: Request ID (for RPC responses)
        - msg: Message payload (varies by type)
        - seq: Sequence number (for orderbook messages)
        
        Special fields:
        - client_order_id: Present in orderbook_delta when your order caused the change
        
        Args:
            data: Parsed message data
        """
        msg_type = data.get('type')
        if self.websocket is None and self.subscriptions.reconciling and msg_type in (
            'orderbook_snapshot', 'orderbook_delta', 'trade', 'ticker', 'error', 'subscribed', 'ok',
        ):
            return
        # Handle streaming updates
        if msg_type in ORDERBOOK_MESSAGES:
            if self.subscriptions.reconciling:
                return
            # Orderbook update
            # Note: orderbook_delta may include 'client_order_id' field when
            # the update was caused by your own order
            msg_payload = data.get('msg', {})
            if isinstance(msg_payload, dict) and 'client_order_id' in msg_payload:
                logger.debug(
                    f"Orderbook update caused by your order: {msg_payload.get('client_order_id')}"
                )
            await self._dispatch_callbacks(self.orderbook_callbacks, data)
        
        elif msg_type == 'trade':
            # Trade update (public market data)
            await self._dispatch_callbacks(self.trade_callbacks, data)
        
        elif msg_type == 'user_order':
            # Order update (private channel)
            await self._dispatch_callbacks(self.order_callbacks, data)
        
        elif msg_type == 'fill':
            # Fill notification (private channel)
            await self._dispatch_callbacks(self.fill_callbacks, data)
        
        elif msg_type == 'market_lifecycle_v2':
            # Market update or lifecycle change
            await self._dispatch_callbacks(self.market_callbacks, data)
        
        elif msg_type == 'ticker':
            # Ticker update (public market data)
            await self._dispatch_callbacks(self.market_callbacks, data)
        
        elif msg_type == 'pong':
            # Pong response (websockets library handles ping/pong automatically)
            logger.debug("Received pong from Kalshi WebSocket")
        
        elif msg_type == 'error':
            # Handle error messages per Kalshi documentation
            error_msg = data.get('msg', {})
            error_code = error_msg.get('code') if isinstance(error_msg, dict) else None
            error_text = error_msg.get('msg') if isinstance(error_msg, dict) else str(error_msg)
            
            # Codes and meanings: Kalshi's WebSocket error table (provider_errors).
            explained = explain_kalshi(None, error_code, error_text)
            self._error_log().record("websocket_command", None, error_code, error_text)
            logger.error(
                f"Kalshi WebSocket error {error_code}: {explained['title']} - {error_text}"
            )
            # A refused update_subscription (e.g. 26 or 27) can also take a seq
            # on its subscription; unseen, the next delta would look like a gap
            # and resync every book on it, sending yet more commands.
            self._forward_sequence_ack(data)
            rejected = self.snapshot_requests.pop(data.get('id'), None)
            if rejected is not None:
                for callback in self.snapshot_rejected_callbacks:
                    try:
                        callback(rejected)
                    except Exception as e:
                        logger.error(f"Snapshot rejection callback failed: {e}", exc_info=True)
                return
            await self.subscriptions.acknowledge(data)

        elif msg_type in ('subscribed', 'ok'):
            # An accepted get_snapshot is complete only once its snapshot arrives.
            self.snapshot_requests.pop(data.get('id'), None)
            self._forward_sequence_ack(data)
            await self.subscriptions.acknowledge(data)
        
        else:
            logger.debug(f"Unknown message type: {msg_type}")

    def _forward_sequence_ack(self, data: Dict[str, Any]) -> None:
        """Pass a command reply that takes a seq on its subscription to consumers.

        ``ok`` and ``error`` replies to update_subscription may carry ``sid``
        and ``seq``; consumers must see them or report a gap.
        https://docs.kalshi.com/websockets/websocket-connection
        """
        if data.get('sid') is None or data.get('seq') is None:
            return
        for callback in self.sequence_ack_callbacks:
            try:
                callback(data)
            except Exception as e:
                logger.error(f"Sequence acknowledgement callback failed: {e}", exc_info=True)

    async def _dispatch_callbacks(self, callbacks: List[Callable], data: Dict[str, Any]):
        """Dispatch message to registered callbacks."""
        for callback in callbacks:
            try:
                if asyncio.iscoroutinefunction(callback):
                    await callback(data)
                else:
                    callback(data)
            except Exception as e:
                logger.error(f"Error in callback: {e}", exc_info=True)
    
    def _retire_socket(self, socket) -> bool:
        """Invalidate this connection once so stale tasks cannot clear a replacement."""
        if socket is None or self.websocket is not socket:
            return False
        self.websocket = None
        self.running = False
        self.subscriptions.reset_connection(disconnected=True)
        self._notify_disconnect()
        return True

    async def close(self):
        """Close WebSocket connection."""
        socket = self.websocket
        if self._retire_socket(socket):
            await socket.close()
            logger.info("Kalshi WebSocket connection closed")


class KalshiOrderbookManager:
    """
    Manage local orderbook state from WebSocket updates.
    
    Kalshi's binary market model:
    - Only bids are displayed (no asks)
    - A bid for YES at price P automatically implies an ask for NO at (100 - P)
    - YES price + NO price = $1.00 (100 cents)
    
    Orderbook updates:
    1. Initial: orderbook_snapshot with full state
    2. Incremental: orderbook_delta with changes only
    
    Each side is a _PriceLevels dict that caches its best price, so best
    bid/ask lookups are O(1); scripts/benchmark_orderbook.py measures them.
    """
    
    def __init__(self):
        """Initialize an empty orderbook manager."""
        # Orderbooks stored as: {ticker: {'yes': _PriceLevels, 'no': _PriceLevels}}
        # _PriceLevels: {price: size} with O(1) set/delete and a cached best price
        self.orderbooks: Dict[str, Dict[str, Dict[int, int]]] = {}
        self.snapshot_received: Dict[str, bool] = {}
        # Monotonic time each book last changed (snapshot or delta); ages
        # must not jump with wall-clock adjustments. Wall time is kept only
        # for display.
        self.last_update: Dict[str, float] = {}
        self.last_update_wall: Dict[str, float] = {}
        # Kalshi numbers orderbook messages per subscription (sid), across
        # all of its markets, so sequences are tracked per sid. Messages
        # without a sid fall back to per-ticker tracking.
        self.last_seq: Dict[str, int] = {}
        self.sequence_keys: Dict[str, str] = {}
        self.sid_tickers: Dict[str, set] = {}
        self.ticker_sids: Dict[str, int] = {}
        self.pending_resync: Dict[str, bool] = {}
        self.sequence_gap_count = 0
        self._resync_callback: Optional[Callable[[str], Any]] = None
        self.clock = time

        # A book that has not changed is still current while the connection
        # that carries it keeps delivering orderbook messages in order. Each
        # connection is an epoch; a book belongs to the epoch of its snapshot.
        # ``feed_alive_at`` is the last orderbook message on the current
        # connection, and ``_epoch_alive_at`` freezes that time for books of
        # earlier connections so they age out instead of staying fresh.
        self._epoch = 0
        self.book_epoch: Dict[str, int] = {}
        # Increment only after an accepted snapshot/delta, for observational
        # consumers that must not mistake rejected messages for price changes.
        self.applied_updates: Dict[str, int] = {}
        self.last_update_applied = False
        self.feed_alive_at: Optional[float] = None
        self._epoch_alive_at: Dict[int, float] = {}

    def set_resync_callback(self, callback: Callable[[str], Any]):
        """Register a callback used to request fresh snapshots after seq gaps."""
        self._resync_callback = callback

    @staticmethod
    def _get_seq(data: Dict[str, Any]) -> Optional[int]:
        """Extract a numeric Kalshi sequence id from a message."""
        seq = data.get('seq')
        if seq is None:
            return None

        if (isinstance(seq, int) and not isinstance(seq, bool) and seq >= 0
                or isinstance(seq, str) and seq.isascii() and seq.isdigit()):
            try:
                return int(seq)
            except ValueError:
                pass
        logger.warning(f"Invalid orderbook seq value: {seq!r}")
        return None

    def _request_resync(self, ticker: str):
        """Mark a book unsafe and request a fresh snapshot once."""
        self.snapshot_received[ticker] = False
        self.pending_resync[ticker] = True

        if not self._resync_callback:
            logger.warning(f"No orderbook resync callback configured for {ticker}")
            return

        try:
            result = self._resync_callback(ticker)
            if asyncio.iscoroutine(result):
                task = asyncio.create_task(result)
                task.add_done_callback(self._log_resync_result)
        except RuntimeError as e:
            logger.error(f"Could not schedule orderbook resync for {ticker}: {e}")
        except Exception as e:
            logger.error(f"Orderbook resync callback failed for {ticker}: {e}", exc_info=True)

    def invalidate_book_backlog(self, ticker: str) -> None:
        """Block entries immediately after locally shedding this book's data."""
        if not self.pending_resync.get(ticker):
            self._request_resync(ticker)

    def note_discarded_sequence(self, span: _DiscardedSequence) -> None:
        """Consume a local discard without treating it as a gap on the wire."""
        ticker = None if span.key.startswith("sid:") else span.key
        self._advance_sequence(span.key, span.first, ticker=ticker)
        if span.contiguous:
            self.last_seq[span.key] = span.last
        else:
            self._advance_sequence(span.key, span.last, ticker=ticker, force_gap=True)

    def sid_for(self, ticker: str) -> Optional[int]:
        """Subscription id that last delivered this ticker's book, if known."""
        return self.ticker_sids.get(ticker)

    def _check_sequence(self, data: Dict[str, Any], ticker: str, *, snapshot: bool) -> bool:
        """Track the message sequence; return False if a delta must be dropped.

        Every message advances its subscription's sequence, including deltas
        for books that are not ready, or the next delta would look like a gap.
        A gap means a message for some market on the subscription was lost,
        so every ready book on it is resynced.
        """
        sid = data.get('sid')
        if data.get('seq') is not None and self._get_seq(data) is None:
            self._reject_book_update(data, "Invalid sequence", ticker)
            return False
        try:
            sid = int(sid) if sid is not None else None
        except (TypeError, ValueError):
            sid = None
        key = f"sid:{sid}" if sid is not None else ticker
        self.sequence_keys[ticker] = key
        if sid is not None:
            self.ticker_sids[ticker] = sid
            self.sid_tickers.setdefault(key, set()).add(ticker)

        seq = self._get_seq(data)
        if seq is None:
            if snapshot:
                self.last_seq.pop(key, None)
            return True
        if snapshot and sid is None:
            # A per-ticker snapshot replaces the book and restarts its sequence.
            self.last_seq[key] = seq
            return True
        return self._advance_sequence(key, seq, ticker=ticker, snapshot=snapshot)

    def note_sequence_ack(self, data: Dict[str, Any]) -> None:
        """Advance a subscription's sequence for a command acknowledgement."""
        seq = self._get_seq(data)
        try:
            sid = int(data.get('sid'))
        except (TypeError, ValueError):
            return
        if seq is not None:
            self._advance_sequence(f"sid:{sid}", seq)

    def _advance_sequence(
        self, key: str, seq: int, *, ticker: Optional[str] = None, snapshot: bool = False,
        force_gap: bool = False,
    ) -> bool:
        """Record ``seq`` on ``key``; on a gap resync its books.

        Returns False only when the current message is a delta that must be
        dropped because the book it would modify can no longer be trusted.
        """
        last_seq = self.last_seq.get(key)
        self.last_seq[key] = seq
        if not force_gap and (last_seq is None or seq == last_seq + 1):
            return True

        affected = sorted(
            other for other in self.sid_tickers.get(key, {ticker} if ticker else set())
            if self.snapshot_received.get(other, False)
            and not (snapshot and other == ticker)
        )
        if ticker and not snapshot and ticker not in affected:
            affected.append(ticker)
        self.sequence_gap_count += 1
        gap = "within discarded updates" if force_gap else f"expected {last_seq + 1}, got {seq}"
        logger.warning(
            "Orderbook sequence gap on %s (%s). Resyncing %d local book(s).",
            key, gap, len(affected),
        )
        for other in affected:
            self._request_resync(other)
        return snapshot or ticker is None

    @staticmethod
    def _log_resync_result(task: asyncio.Task):
        """Log failures from async snapshot-resync requests."""
        try:
            task.result()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"Orderbook resync request failed: {e}", exc_info=True)

    @staticmethod
    def _get_ticker(data: Dict[str, Any]) -> Optional[str]:
        """Extract ticker from an official orderbook message."""
        msg = data.get('msg')
        if not isinstance(msg, dict):
            return None
        ticker = msg.get('market_ticker')
        return ticker if isinstance(ticker, str) and ticker.strip() else None

    def _reject_book_update(self, data, reason, ticker=None):
        """Invalidate identifiable books without publishing partial state."""
        logger.warning("Rejected Kalshi orderbook update for %s: %s", ticker, reason)
        affected = {ticker} if ticker else self.sid_tickers.get(
            f"sid:{data.get('sid')}", set(self.orderbooks))
        for market in sorted(affected):
            # An invalid snapshot may be the response to an earlier resync;
            # request its replacement. Deltas cannot repair an invalid book.
            if not self.pending_resync.get(market) or data.get('type') == 'orderbook_snapshot':
                self._request_resync(market)

    @staticmethod
    def _price_to_cents(value: Any) -> Optional[int]:
        """Convert Kalshi fixed-point dollar prices to cents."""
        if value is None:
            return None

        try:
            from ..utils.fixed_point import cents
            return cents(value)
        except (TypeError, ValueError, InvalidOperation, OverflowError):
            logger.warning(f"Invalid orderbook price value: {value!r}")
            return None

    @staticmethod
    def _yes_price_to_internal_bid_cents(price: int, side: str) -> Optional[int]:
        """
        Convert a documented use_yes_price=true WebSocket price into the bot's
        internal bid model.

        Internally, both books are stored as outcome-side bids. With
        use_yes_price=true, Kalshi reports NO-side orderbook levels on the YES
        price scale, so a NO level at 0.70 means a 30c NO bid.
        """
        if price < 0 or price > 100:
            logger.warning(f"Orderbook price outside 0-100 cents: {price}")
            return None

        if side == 'no':
            return round(100 - price, 2)

        return price

    @staticmethod
    def _size_to_contracts(value: Any) -> Optional[float]:
        """Convert Kalshi sizes and signed deltas at 0.01-contract precision."""
        try:
            from ..utils.fixed_point import quantity
            size = quantity(value, signed=True)
            if not math.isfinite(size):
                raise ValueError("Nonfinite orderbook quantity")
            return size
        except (TypeError, ValueError, InvalidOperation, OverflowError):
            logger.warning(f"Invalid orderbook size value: {value!r}")
            return None

    @classmethod
    def _parse_snapshot_levels(cls, payload: Dict[str, Any], side: str) -> Dict[int, int]:
        """Validate every level before publishing either side of a snapshot."""
        levels: Dict[int, int] = {}

        fixed_point_key = f"{side}_dollars_fp"
        raw_levels = payload.get(fixed_point_key, [])
        if not isinstance(raw_levels, list):
            raise ValueError(f"{fixed_point_key} must be an array")
        seen = set()

        for level in raw_levels:
            if not isinstance(level, (list, tuple)) or len(level) != 2:
                raise ValueError(f"Invalid {side} snapshot level")
            price = cls._price_to_cents(level[0])
            if price is not None:
                price = cls._yes_price_to_internal_bid_cents(price, side)
            size = cls._size_to_contracts(level[1])
            if price is None or size is None or size < 0:
                raise ValueError(f"Invalid {side} snapshot price or quantity")
            if price in seen:
                raise ValueError(f"Duplicate {side} snapshot price")
            seen.add(price)
            if size > 0:
                levels[price] = size

        return levels
    
    def handle_snapshot(self, data: Dict[str, Any]):
        """
        Handle initial orderbook_snapshot message.
        
        Args:
            data: Orderbook snapshot with full state
        """
        payload = data.get('msg')
        if not isinstance(payload, dict):
            self._reject_book_update(data, "Snapshot missing msg payload")
            return
        ticker = self._get_ticker(data)
        if not ticker:
            self._reject_book_update(data, "Snapshot missing ticker")
            return
        if not self._check_sequence(data, ticker, snapshot=True):
            return

        try:
            replacement = {
                side: _PriceLevels(self._parse_snapshot_levels(payload, side))
                for side in ('yes', 'no')
            }
        except ValueError as error:
            self._reject_book_update(data, str(error), ticker)
            return
        self.orderbooks[ticker] = replacement
        
        self.snapshot_received[ticker] = True
        self.book_epoch[ticker] = self._epoch
        self.last_update[ticker] = self.clock.monotonic()
        self.last_update_wall[ticker] = self.clock.time()
        self.pending_resync[ticker] = False
        self.applied_updates[ticker] = self.applied_updates.get(ticker, 0) + 1
        
        logger.info(
            f"Orderbook snapshot: {ticker} "
            f"(YES: {len(self.orderbooks[ticker]['yes'])} levels, "
            f"NO: {len(self.orderbooks[ticker]['no'])} levels)"
        )
        return True
    
    def handle_delta(self, data: Dict[str, Any]):
        """
        Handle incremental orderbook_delta message.
        
        Args:
            data: Orderbook delta with changes only
        """
        payload = data.get('msg')
        if not isinstance(payload, dict):
            self._reject_book_update(data, "Delta missing msg payload")
            return
        ticker = self._get_ticker(data)
        if not ticker:
            self._reject_book_update(data, "Delta missing ticker")
            return
        if not self._check_sequence(data, ticker, snapshot=False):
            return

        # Wait for snapshot before processing deltas
        if not self.snapshot_received.get(ticker, False):
            logger.warning(f"Received delta before snapshot for {ticker}, ignoring")
            return
        if self.book_epoch.get(ticker) != self._epoch:
            # The book came from an earlier connection; its deltas cannot be
            # applied until this connection delivers a fresh snapshot.
            logger.debug(f"Delta for {ticker} before reconnect snapshot, ignoring")
            return

        side = payload.get('side')
        if side not in ('yes', 'no'):
            self._reject_book_update(data, "Delta has invalid side", ticker)
            return

        price = self._price_to_cents(payload.get('price_dollars'))
        if price is None:
            self._reject_book_update(data, "Delta has invalid price", ticker)
            return
        price = self._yes_price_to_internal_bid_cents(price, side)
        if price is None:
            self._reject_book_update(data, "Delta price outside valid range", ticker)
            return

        delta = self._size_to_contracts(payload.get('delta_fp'))
        if delta is None:
            self._reject_book_update(data, "Delta has invalid quantity", ticker)
            return
        current_size = self.orderbooks[ticker][side].get(price, 0)
        new_size = float(Decimal(str(current_size)) + Decimal(str(delta)))
        if not math.isfinite(new_size) or new_size < 0:
            self._reject_book_update(data, "Delta produces invalid depth", ticker)
            return

        if new_size == 0:
            self.orderbooks[ticker][side].pop(price, None)
        else:
            self.orderbooks[ticker][side][price] = new_size

        self.last_update[ticker] = self.clock.monotonic()
        self.last_update_wall[ticker] = self.clock.time()
        self.applied_updates[ticker] = self.applied_updates.get(ticker, 0) + 1
        return True
    
    def update_orderbook(self, data: Dict[str, Any]):
        """
        Update local orderbook from WebSocket message.
        Automatically detects snapshot vs delta.
        
        Args:
            data: Orderbook message (snapshot or delta)
        """
        self.last_update_applied = False
        if not isinstance(data, dict):
            self._reject_book_update({}, "Invalid message envelope")
            return
        msg_type = data.get('type')

        if msg_type == 'orderbook_snapshot':
            self.last_update_applied = bool(self.handle_snapshot(data))
        elif msg_type == 'orderbook_delta':
            self.last_update_applied = bool(self.handle_delta(data))
        else:
            logger.warning(f"Ignoring non-orderbook message type: {msg_type}")
        if self.last_update_applied:
            self.feed_alive_at = self.clock.monotonic()
    
    def get_best_bid(self, ticker: str, side: str = 'yes') -> Optional[int]:
        """
        Get best bid price (highest price buyers willing to pay).
        O(1): each side caches its highest price (see _PriceLevels).
        
        Args:
            ticker: Market ticker
            side: 'yes' or 'no'
            
        Returns:
            Best bid price in cents, or None if no bids
        """
        orderbook = self.orderbooks.get(ticker)
        if not orderbook or side not in orderbook:
            return None
        
        levels = orderbook[side]
        if not levels:
            return None
        
        # Best bid = highest price
        return _best_price(levels)
    
    def get_best_ask(self, ticker: str, side: str = 'yes') -> Optional[int]:
        """
        Get best ask price (lowest price sellers willing to accept).
        
        In Kalshi's binary market model:
        - A YES bid at price P implies a NO ask at (100 - P)
        - A NO bid at price P implies a YES ask at (100 - P)
        
        O(1): each side caches its highest price (see _PriceLevels).
        
        Args:
            ticker: Market ticker
            side: 'yes' or 'no'
            
        Returns:
            Best ask price in cents, or None if no asks
        """
        orderbook = self.orderbooks.get(ticker)
        if not orderbook:
            return None
        
        # In binary markets: YES ask = 100 - NO bid
        opposite_side = 'no' if side == 'yes' else 'yes'
        opposite_levels = orderbook.get(opposite_side, {})
        
        if not opposite_levels:
            return None
        
        # Best ask for YES = 100 - best bid for NO
        best_opposite_bid = _best_price(opposite_levels)
        return round(100 - best_opposite_bid, 2)
    
    def get_best_bid_ask(self, ticker: str, side: str = 'yes') -> tuple[Optional[int], Optional[int]]:
        """
        Get best bid and ask prices.
        Zero network round-trips; O(1) lookups from local state.
        
        Args:
            ticker: Market ticker
            side: 'yes' or 'no'
            
        Returns:
            Tuple of (best_bid, best_ask) in cents
        """
        best_bid = self.get_best_bid(ticker, side)
        best_ask = self.get_best_ask(ticker, side)
        
        return best_bid, best_ask
    
    def get_spread(self, ticker: str, side: str = 'yes') -> Optional[int]:
        """
        Get bid-ask spread.
        
        Args:
            ticker: Market ticker
            side: 'yes' or 'no'
            
        Returns:
            Spread in cents, or None if incomplete orderbook
        """
        best_bid, best_ask = self.get_best_bid_ask(ticker, side)
        
        if best_bid is None or best_ask is None:
            return None
        
        return best_ask - best_bid
    
    def get_depth(self, ticker: str, side: str = 'yes', price: Optional[int] = None) -> int:
        """
        Get orderbook depth (total size) at a price level or entire side.
        
        Args:
            ticker: Market ticker
            side: 'yes' or 'no'
            price: Specific price level (None = total depth)
            
        Returns:
            Total size in contracts
        """
        orderbook = self.orderbooks.get(ticker)
        if not orderbook or side not in orderbook:
            return 0
        
        levels = orderbook[side]
        
        if price is not None:
            # Depth at specific price
            return levels.get(price, 0)
        else:
            # Total depth across all levels
            return sum(levels.values())
    
    def book_version(self, ticker: str) -> int:
        """Accepted snapshots/deltas for ``ticker``; rejected messages never count."""
        return self.applied_updates.get(ticker, 0)

    def is_ready(self, ticker: str) -> bool:
        """
        Check if orderbook has received initial snapshot.
        
        Args:
            ticker: Market ticker
            
        Returns:
            True if snapshot received and orderbook is ready
        """
        return self.snapshot_received.get(ticker, False) and not self.pending_resync.get(ticker, False)
    
    def is_stale(self, ticker: str, max_age_seconds: float = 5.0) -> bool:
        """
        Check if orderbook data is stale.
        
        Args:
            ticker: Market ticker
            max_age_seconds: Maximum age in seconds before considering stale
            
        Returns:
            True if orderbook is stale or not found
        """
        if not self.is_ready(ticker):
            return True

        age = self.get_age_seconds(ticker)
        return age is None or age > max_age_seconds

    def has_current_snapshot(self, ticker: str) -> bool:
        """Whether a usable snapshot arrived on the current connection."""
        return self.is_ready(ticker) and self.book_epoch.get(ticker) == self._epoch

    def resync_backlog(self, tickers=None) -> tuple:
        """(books awaiting a snapshot on the current connection, books that had one).

        Only books that were ready before count: a market never snapshotted is
        still starting, not resyncing. ``tickers`` limits the count to books
        still followed, so markets dropped from the subscription do not stay
        counted forever.
        """
        followed = None if tickers is None else set(tickers)
        awaiting = total = 0
        for ticker, epoch in self.book_epoch.items():
            if followed is not None and ticker not in followed:
                continue
            total += 1
            if epoch != self._epoch or self.pending_resync.get(ticker, False):
                awaiting += 1
        return awaiting, total

    def has_received_snapshot(self, ticker: str) -> bool:
        """Whether any valid snapshot was applied, including before a gap or reconnect."""
        return ticker in self.book_epoch

    def mark_stream_down(self) -> None:
        """Start a new epoch when the connection carrying the books is lost.

        Books from the lost connection keep their levels so forced exits can
        still use a last-known bid, but they stop being confirmed and age out.
        Their deltas are ignored until the new connection sends a snapshot.
        """
        if self.feed_alive_at is not None:
            self._epoch_alive_at[self._epoch] = self.feed_alive_at
        self._epoch += 1
        self.feed_alive_at = None
        # Subscription ids are per connection and may be reused by the next.
        self.last_seq.clear()
        self.sequence_keys.clear()
        self.sid_tickers.clear()
        self.ticker_sids.clear()

    def get_age_seconds(self, ticker: str) -> Optional[float]:
        """
        Seconds since the book was last known to be current.

        That is the later of its last change and the last orderbook message on
        the connection it belongs to: messages arrive in order, so a later
        message on the same connection shows no change for this book was
        missed. A quiet market therefore stays fresh while the feed flows.

        Args:
            ticker: Market ticker

        Returns:
            Age in seconds or None if not found
        """
        last_change = self.last_update.get(ticker)
        if last_change is None:
            return None

        epoch = self.book_epoch.get(ticker, self._epoch)
        alive = (
            self.feed_alive_at if epoch == self._epoch
            else self._epoch_alive_at.get(epoch)
        )
        confirmed_at = last_change if alive is None else max(last_change, alive)
        return self.clock.monotonic() - confirmed_at

    def get_quiet_seconds(self, ticker: str) -> Optional[float]:
        """Seconds since the book last changed."""
        if ticker not in self.last_update:
            return None
        return self.clock.monotonic() - self.last_update[ticker]
    
    def get_orderbook_snapshot(self, ticker: str) -> Optional[Dict[str, Any]]:
        """
        Get orderbook snapshot in REST API format for liquidity checks.
        
        Converts internal {price: size} format to REST API format:
        {'yes': [{'price': int, 'type': 'bid', 'size': int}, ...],
         'no': [{'price': int, 'type': 'bid', 'size': int}, ...]}
        
        In Kalshi's binary market model:
        - Only bids are displayed (no asks in raw data)
        - A YES bid at price P implies a NO ask at (100 - P)
        - A NO bid at price P implies a YES ask at (100 - P)
        
        Args:
            ticker: Market ticker
            
        Returns:
            Orderbook dict in REST API format, or None if not ready
        """
        if not self.is_ready(ticker):
            return None
        
        orderbook = self.orderbooks.get(ticker)
        if not orderbook:
            return None
        
        yes_levels = []
        no_levels = []
        
        # YES side - all entries are bids
        for price, size in orderbook['yes'].items():
            yes_levels.append({
                'price': price,
                'type': 'bid',
                'size': size
            })
        
        # NO side - all entries are bids
        for price, size in orderbook['no'].items():
            no_levels.append({
                'price': price,
                'type': 'bid',
                'size': size
            })
        
        # Add implied asks (YES ask = 100 - NO bid, NO ask = 100 - YES bid)
        # This matches the REST API format where both bids and asks are shown
        for price, size in orderbook['no'].items():
            # NO bid at P implies YES ask at (100 - P)
            yes_levels.append({
                'price': round(100 - price, 2),
                'type': 'ask',
                'size': size
            })
        
        for price, size in orderbook['yes'].items():
            # YES bid at P implies NO ask at (100 - P)
            no_levels.append({
                'price': round(100 - price, 2),
                'type': 'ask',
                'size': size
            })
        
        return {
            'yes': yes_levels,
            'no': no_levels
        }
    
    def get_stats(self, ticker: str) -> Dict[str, Any]:
        """
        Get orderbook statistics.
        
        Args:
            ticker: Market ticker
            
        Returns:
            Dict with orderbook stats
        """
        orderbook = self.orderbooks.get(ticker)
        if not orderbook:
            return {'error': 'Orderbook not found'}
        
        yes_bid, yes_ask = self.get_best_bid_ask(ticker, 'yes')
        no_bid, no_ask = self.get_best_bid_ask(ticker, 'no')
        
        return {
            'ticker': ticker,
            'ready': self.is_ready(ticker),
            'last_update': self.last_update_wall.get(ticker),
            'last_seq': self.last_seq.get(self.sequence_keys.get(ticker, ticker)),
            'pending_resync': self.pending_resync.get(ticker, False),
            'sequence_gap_count': self.sequence_gap_count,
            'age_seconds': self.get_age_seconds(ticker),
            'quiet_seconds': self.get_quiet_seconds(ticker),
            'is_stale': self.is_stale(ticker),
            'yes': {
                'levels': len(orderbook['yes']),
                'best_bid': yes_bid,
                'best_ask': yes_ask,
                'spread': self.get_spread(ticker, 'yes'),
                'depth': self.get_depth(ticker, 'yes')
            },
            'no': {
                'levels': len(orderbook['no']),
                'best_bid': no_bid,
                'best_ask': no_ask,
                'spread': self.get_spread(ticker, 'no'),
                'depth': self.get_depth(ticker, 'no')
            }
        }
