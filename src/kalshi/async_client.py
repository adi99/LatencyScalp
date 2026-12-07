"""
Kalshi async client using official kalshi-python-async SDK.

This wraps the official SDK for REST-style actions and uses a dedicated
Trade API WebSocket for streaming orderbook/order/fill updates.
"""

import asyncio
import time
import uuid
import math
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Dict, List, Optional, Any, Callable, Awaitable

try:
    from kalshi_python_async import Configuration, KalshiClient
    from kalshi_python_async.api.exchange_api import ExchangeApi
    from kalshi_python_async.models import *
except ModuleNotFoundError as exc:
    if exc.name and exc.name.startswith("kalshi_python_async"):
        raise ImportError(
            "kalshi-python-async is not installed. Use Python 3.13+ and run: "
            "python -m pip install -r requirements.txt"
        ) from exc
    raise ImportError(
        "kalshi-python-async is installed, but one of its dependencies could not "
        f"be imported ({exc.name!r}). Recreate the virtual environment with "
        "Python 3.13+ and reinstall requirements."
    ) from exc
except ImportError as exc:
    raise ImportError(
        "kalshi-python-async could not be imported from this Python environment. "
        "Recreate the virtual environment with Python 3.13+ and reinstall "
        f"requirements. Original error: {exc}"
    ) from exc

from ..utils.logger import get_logger
from ..utils.provider_errors import ProviderErrorLog
from ..utils.cache import MarketMetadataCache
from ..utils.retry import RateLimiter, WritePriority, exponential_backoff
from ..utils.timestamps import parse_timestamp
from .auth import KalshiAuth
from .sharding import ShardRouting, exchange_index as valid_exchange_index, shard_cash
from .rest_policy import BoundedRESTClient, SubmissionUncertain, http_status, retryable_rest_error
from .websocket import KalshiWebSocket, KalshiOrderbookManager

# Streaming WebSocket reconnect backoff: doubles from the base to the cap.
STREAM_RECONNECT_BASE_SECONDS = 2.0
STREAM_RECONNECT_MAX_SECONDS = 30.0

# Snapshot recovery after a sequence gap: each get_snapshot must be answered
# with a snapshot within the timeout. A failed or rejected request is retried
# after a doubling delay; after the last attempt the stream is rebuilt, since
# resubscribing delivers a fresh snapshot for every book.
SNAPSHOT_RESPONSE_TIMEOUT_SECONDS = 2.0
SNAPSHOT_RETRY_BASE_SECONDS = 0.25
SNAPSHOT_MAX_ATTEMPTS = 3
SNAPSHOT_WATCHDOG_INTERVAL_SECONDS = 0.25

logger = get_logger(__name__)


class KalshiAsyncClient(ShardRouting):
    """
    Async Kalshi client using official SDK.
    
    Provides a clean interface for the bot while combining the official
    kalshi-python-async SDK with a dedicated streaming WebSocket.
    """
    
    def __init__(self, base_url: str, key_id: str, private_key_path: str,
                 read_rate_limit: int = 200, write_rate_limit: int = 100,
                 read_token_capacity: Optional[int] = None,
                 write_token_capacity: Optional[int] = None,
                 auto_refresh_rate_limits: bool = True,
                 orderbook_manager: Optional['KalshiOrderbookManager'] = None,
                 ws_url: Optional[str] = None,
                 subaccount: int = 0,
                 order_group_id: Optional[str] = None,
                 event_recorder=None,
                 rest_connect_timeout_seconds: float = 1.0,
                 rest_request_timeout_seconds: float = 2.0,
                 rest_operation_timeout_seconds: float = 5.0,
                 *, capture_orderbooks: bool = True):
        """
        Initialize Kalshi async client with persistent connection and rate limiting.
        
        Args:
            base_url: Kalshi API base URL
            key_id: API key ID
            private_key_path: Path to private key file
            read_rate_limit: Read token refill rate per second
            write_rate_limit: Write token refill rate per second
            read_token_capacity: Read token bucket capacity
            write_token_capacity: Write token bucket capacity
            auto_refresh_rate_limits: Fetch account limits and endpoint costs on connect
            orderbook_manager: Orderbook manager to update with WebSocket data (REQUIRED)
            ws_url: Kalshi Trade API WebSocket URL for streaming data
        """
        self.base_url = base_url
        for value in (rest_connect_timeout_seconds, rest_request_timeout_seconds,
                      rest_operation_timeout_seconds):
            if not math.isfinite(value) or value <= 0:
                raise ValueError("Kalshi REST timeouts must be finite and positive")
        if not rest_connect_timeout_seconds <= rest_request_timeout_seconds <= rest_operation_timeout_seconds:
            raise ValueError("Kalshi REST timeouts must satisfy connect <= request <= operation")
        self.rest_request_timeout_seconds = rest_request_timeout_seconds
        self.rest_operation_timeout_seconds = rest_operation_timeout_seconds
        self.order_submission_deadline = None
        self.ws_url = ws_url or "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
        self.key_id = key_id
        from src.utils.account_routing import account_routing
        self.subaccount, self.order_group_id = account_routing(subaccount, order_group_id)
        self.order_group_state: Dict[str, Any] = {}
        self.market_shards: Dict[str, int] = {}
        self.event_recorder = event_recorder
        self.capture_orderbooks = capture_orderbooks
        
        # Load private key
        with open(private_key_path, 'r') as f:
            self.private_key_pem = f.read()
        signer = KalshiAuth(key_id, private_key_path)

        # Configure SDK with persistent connection settings
        self.config = Configuration(host=base_url)
        self.config.api_key_id = key_id
        if not signer.is_ed25519:
            # The SDK signs with RSA keys itself; it refuses Ed25519 keys.
            self.config.private_key_pem = self.private_key_pem

        # Connection pooling settings
        self.config.connection_pool_maxsize = 100  # Max connections in pool
        self.config.retries = 0  # Retries are centralized below so every attempt is token-limited.

        # Initialize client (maintains persistent connection)
        self.client = KalshiClient(self.config)
        self.client.rest_client = BoundedRESTClient(
            self.config, rest_connect_timeout_seconds, rest_request_timeout_seconds,
        )
        if signer.is_ed25519:
            # Same hook the SDK uses for its own RSA signer.
            self.client.kalshi_auth = signer
        self.exchange_api = ExchangeApi(self.client)

        # Streaming WebSocket for orderbook/order/fill data. REST/SDK methods are
        # used for account reads and order actions.
        self.stream_ws = KalshiWebSocket(
            ws_url=self.ws_url,
            key_id=key_id,
            private_key_path=private_key_path
        )
        self.stream_ws_task: Optional[asyncio.Task] = None
        # One Kalshi error log for the stream and REST calls (dashboard).
        self.errors = getattr(self.stream_ws, "errors", None) or ProviderErrorLog("kalshi")
        self._orders_subscribed = False
        self._fills_subscribed = False
        self._market_lifecycle_subscribed = False
        
        # Connection state
        self.connected = False
        self._closing = False
        self._entries_blocked = False
        self.connection_lock = asyncio.Lock()
        
        # WebSocket callbacks
        self.orderbook_callbacks = []
        self.order_callbacks = []
        self.fill_callbacks = []
        self.trade_callbacks = []
        self.market_callbacks = []
        # Which markets' lifecycle events matter (set by the engine). The
        # lifecycle channel covers every Kalshi market: at the top of each hour
        # thousands of hourly crypto/commodity markets settle at once. None
        # passes every event.
        self.market_update_filter: Optional[Callable[[str], bool]] = None
        self.market_updates_ignored = 0
        self.api_error_callbacks = []
        self.auth_error_count = 0
        
        # External orderbook manager (REQUIRED - will be updated with WebSocket data)
        self.orderbook_manager = orderbook_manager or KalshiOrderbookManager()
        # Wired in by the bot and the executor after construction.
        self.latency_tracker = None
        self.order_submission_validator = None
        # Tickers awaiting a resync, by orderbook subscription id.
        self._pending_resyncs: Dict[Any, set] = {}
        # Requested snapshots not yet received: {ticker: {attempts, deadline}}.
        # Their books stay unready (no entries) until the snapshot is applied.
        self._snapshot_recovery: Dict[str, Dict[str, Any]] = {}
        self._snapshot_watchdog_task: Optional[asyncio.Task] = None
        if hasattr(self.orderbook_manager, "set_resync_callback"):
            self.orderbook_manager.set_resync_callback(self._request_orderbook_resync)
        
        # Register orderbook manager to receive WebSocket updates
        self.on_orderbook_update(self.orderbook_manager.update_orderbook)
        if hasattr(self.orderbook_manager, "mark_stream_down"):
            self.stream_ws.on_disconnect(self.orderbook_manager.mark_stream_down)
        if hasattr(self.orderbook_manager, "note_sequence_ack"):
            self.stream_ws.on_sequence_ack(self.orderbook_manager.note_sequence_ack)
        if hasattr(self.orderbook_manager, "invalidate_book_backlog"):
            self.stream_ws.on_book_overload(self.orderbook_manager.invalidate_book_backlog)
            self.stream_ws.on_discarded_sequence(self.orderbook_manager.note_discarded_sequence)
        if hasattr(self.stream_ws, "on_snapshot_rejected"):
            self.stream_ws.on_snapshot_rejected(self._handle_snapshot_rejected)
        # Resubscribing on a new connection delivers fresh snapshots, so
        # requests made on the old one are moot.
        self.stream_ws.on_disconnect(self._snapshot_recovery.clear)
        self.stream_ws.on_orderbook_update(self._handle_orderbook_update)
        self.stream_ws.on_order_update(self._handle_order_update)
        self.stream_ws.on_fill(self._handle_fill_update)
        self.stream_ws.on_trade(self._handle_trade_update)
        self.stream_ws.on_market_update(self._handle_market_update)
        logger.info("Registered orderbook manager to receive WebSocket updates")

        # WebSocket-backed read caches.
        self.orders_by_id: Dict[str, Dict[str, Any]] = {}
        self.fills: List[Dict[str, Any]] = []
        self.max_cached_fills = 5000
        
        # Market metadata cache (5 minute TTL)
        self.market_cache = MarketMetadataCache(ttl=300)
        
        # REST rate limiter. WebSocket market data does not spend these tokens.
        self.rate_limiter = RateLimiter(
            read_limit=read_rate_limit,
            write_limit=write_rate_limit,
            read_capacity=read_token_capacity,
            write_capacity=write_token_capacity
        )
        self.auto_refresh_rate_limits = auto_refresh_rate_limits
        
        # Batch order queue
        self.order_queue: List[Dict[str, Any]] = []
        self.order_queue_lock = asyncio.Lock()
        self.batch_size = 10  # Orders per batch
        self.batch_interval = 0.1  # Seconds between batches
        
        # Heartbeat for keeping connection alive
        self.heartbeat_task = None
        self.heartbeat_interval = 30  # seconds
        self.last_activity = time.monotonic()
        
        logger.info(
            f"Initialized Kalshi async client with token limiting: "
            f"read={read_rate_limit} tokens/s, write={write_rate_limit} tokens/s"
        )

    async def refresh_rate_limits_from_kalshi(self):
        """Fetch current Kalshi token budgets and endpoint costs from the SDK."""
        async def _get_limits():
            return await self.client.get_account_api_limits()

        async def _get_costs():
            return await self.client.get_account_endpoint_costs()

        limits_response = await self._execute_with_rate_limit(
            _get_limits,
            bucket="read",
            endpoint="get_account_api_limits",
            method="GET",
            path="/account/limits",
            max_retries=2,
            initial_delay=1.0,
            max_delay=10.0,
        )
        costs_response = await self._execute_with_rate_limit(
            _get_costs,
            bucket="read",
            endpoint="get_account_endpoint_costs",
            method="GET",
            path="/account/endpoint_costs",
            max_retries=2,
            initial_delay=1.0,
            max_delay=10.0,
        )

        limits = self._as_dict(limits_response)
        costs = self._as_dict(costs_response)

        read = limits.get("read") or {}
        write = limits.get("write") or {}
        self.rate_limiter.configure_limits(
            read_limit=read.get("refill_rate"),
            write_limit=write.get("refill_rate"),
            read_capacity=read.get("bucket_capacity"),
            write_capacity=write.get("bucket_capacity"),
        )

        endpoint_costs = {}
        for item in costs.get("endpoint_costs") or []:
            if not isinstance(item, dict):
                continue
            method = item.get("method")
            path = item.get("path")
            cost = item.get("cost")
            if method and path and cost is not None:
                endpoint_costs[f"{method.upper()} {path}"] = cost

        self.rate_limiter.update_endpoint_costs(
            default_cost=costs.get("default_cost"),
            endpoint_costs=endpoint_costs,
        )
        logger.info(
            "Loaded Kalshi API limits: tier=%s read=%s write=%s endpoint_overrides=%d",
            limits.get("usage_tier"),
            read,
            write,
            len(endpoint_costs),
        )
        if str(limits.get("usage_tier") or "").lower() == "basic":
            # https://docs.kalshi.com/api-reference/account/upgrade-account-api-usage-level
            logger.warning(
                "Kalshi API tier is Basic: lower write budget and no subaccounts. "
                "Advanced is granted on request (POST /account/api_usage_level/upgrade) "
                "once 1 of your last 100 orders was placed via the API."
            )

    async def connect(self):
        """
        Establish persistent connection to Kalshi.
        Connection is maintained throughout bot lifetime.
        """
        async with self.connection_lock:
            if self.connected:
                logger.debug("Already connected to Kalshi")
                return
            self._closing = False
            
            try:
                if self.auto_refresh_rate_limits:
                    try:
                        await self.refresh_rate_limits_from_kalshi()
                    except Exception as refresh_error:
                        logger.warning(
                            "Could not refresh Kalshi API limits; using configured token defaults: %s",
                            refresh_error,
                        )

                # Start the streaming WebSocket that carries orderbook snapshots,
                # deltas, order updates, and fills.
                await self.stream_ws.connect()
                self.connected = True
                self.stream_ws_task = asyncio.create_task(self._stream_ws_loop())
                logger.info("✓ Connected to Kalshi with persistent connection")
                
                # Start heartbeat to keep connection alive
                self.heartbeat_task = asyncio.create_task(self._heartbeat_loop())
                
            except Exception as e:
                logger.error(f"Failed to connect to Kalshi: {e}")
                raise

    async def _connect_and_resubscribe(self):
        """Open the streaming WebSocket and replay every earlier subscription."""
        subscribed_tickers = list(getattr(self.stream_ws, 'desired_tickers', self.stream_ws.subscribed_tickers))
        await self.stream_ws.connect()
        if subscribed_tickers:
            await self.stream_ws.subscribe_orderbook(subscribed_tickers)
        if self._orders_subscribed:
            await self.stream_ws.subscribe_orders()
        if self._fills_subscribed:
            await self.stream_ws.subscribe_fills()
        if self._market_lifecycle_subscribed:
            await self.stream_ws.subscribe_market_lifecycle()

    async def _stream_ws_loop(self):
        """Keep the Kalshi streaming WebSocket alive and resubscribe on reconnect.

        Reconnects retry until the client closes, with exponential backoff
        (STREAM_RECONNECT_BASE_SECONDS doubling to STREAM_RECONNECT_MAX_SECONDS)
        that a successful reconnect resets, as Kalshi recommends:
        https://docs.kalshi.com/getting_started/quick_start_websockets
        """
        delay = STREAM_RECONNECT_BASE_SECONDS
        while self.connected:
            try:
                await self.stream_ws.listen()
                if not self.connected:
                    break
                logger.warning(
                    "Kalshi streaming WebSocket listener ended; reconnecting in %.0f seconds...", delay,
                )
            except asyncio.CancelledError:
                logger.info("Kalshi streaming WebSocket loop cancelled")
                break
            except Exception as e:
                if not self.connected:
                    break
                logger.error(f"Kalshi streaming WebSocket disconnected: {e}")
                logger.info("Reconnecting Kalshi streaming WebSocket in %.0f seconds...", delay)

            while self.connected:
                try:
                    await asyncio.sleep(delay)
                    if not self.connected:
                        break
                    await self._connect_and_resubscribe()
                    delay = STREAM_RECONNECT_BASE_SECONDS
                    logger.info("Kalshi streaming WebSocket reconnected")
                    break
                except asyncio.CancelledError:
                    logger.info("Kalshi streaming WebSocket loop cancelled")
                    return
                except Exception as reconnect_error:
                    try:
                        await self.stream_ws.close()
                    except Exception:
                        logger.exception("Failed to close the incomplete Kalshi connection")
                    delay = min(delay * 2, STREAM_RECONNECT_MAX_SECONDS)
                    logger.error(
                        "Kalshi streaming WebSocket reconnect failed: %s; next attempt in %.0f seconds",
                        reconnect_error, delay,
                    )
    
    async def _heartbeat_loop(self):
        """
        Maintain persistent connection with periodic heartbeat.
        Prevents connection timeout and detects disconnections.
        """
        logger.info("Started connection heartbeat")
        
        while self.connected:
            try:
                await asyncio.sleep(self.heartbeat_interval)
                
                # The stream worker owns reconnects, including backoff. Only
                # recover here if that worker has actually stopped.
                idle_time = time.monotonic() - self.last_activity
                if idle_time > self.heartbeat_interval and (
                    self.stream_ws_task is None or self.stream_ws_task.done()
                ):
                    await self._reconnect()
                
            except asyncio.CancelledError:
                logger.info("Heartbeat loop cancelled")
                break
            except Exception as e:
                logger.error(f"Heartbeat error: {e}")
    
    async def _reconnect(self):
        """Reconnect if connection is lost."""
        if self._closing:
            logger.info("Skipping reconnect while Kalshi client is shutting down")
            return

        logger.warning("Connection lost, attempting to reconnect...")

        async with self.connection_lock:
            subscribed_tickers = list(getattr(self.stream_ws, 'desired_tickers', self.stream_ws.subscribed_tickers))
            self.connected = False

            # Stop any existing listener before rebuilding stream state.
            if self.stream_ws_task and not self.stream_ws_task.done():
                self.stream_ws_task.cancel()
                try:
                    await self.stream_ws_task
                except asyncio.CancelledError:
                    pass
            self.stream_ws_task = None

            try:
                await self.stream_ws.close()
            except Exception as close_error:
                logger.warning(f"Error closing stale Kalshi stream during reconnect: {close_error}")

            for attempt in range(3):
                try:
                    await asyncio.sleep(2 ** attempt)  # Exponential backoff

                    # Restore streaming channel and replay prior subscriptions.
                    getattr(self.stream_ws, 'desired_tickers', self.stream_ws.subscribed_tickers).update(subscribed_tickers)
                    await self._connect_and_resubscribe()

                    self.connected = True
                    self.stream_ws_task = asyncio.create_task(self._stream_ws_loop())
                    logger.info(f"Reconnected to Kalshi (attempt {attempt + 1})")
                    return

                except Exception as e:
                    logger.error(f"Reconnection attempt {attempt + 1} failed: {e}")
                    try:
                        await self.stream_ws.close()
                    except Exception:
                        pass

            if self._closing:
                return
            # Never leave the feed down: the stream loop keeps retrying with
            # backoff until it reconnects or the client closes. Until then
            # books age out, so no entry trades on a stale book.
            logger.error("Failed to reconnect after 3 attempts; retrying in the background with backoff")
            getattr(self.stream_ws, 'desired_tickers', self.stream_ws.subscribed_tickers).update(subscribed_tickers)
            self.connected = True
            self.stream_ws_task = asyncio.create_task(self._stream_ws_loop())

    def _update_activity(self):
        """Update last activity timestamp."""
        self.last_activity = time.monotonic()

    def on_api_error(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for authenticated REST API failures."""
        self.api_error_callbacks.append(callback)

    @staticmethod
    def _error_detail(error: Exception) -> tuple:
        """(HTTP status, error code, message) from an SDK exception, where it has them.

        Kalshi REST errors look like {"error": {"code": ..., "message": ..., "details": ...}}.
        The retry helper wraps the last failure (RetryExhaustedError), so the cause
        chain is followed to the SDK exception that carries the status.
        """
        seen = 0
        while getattr(error, "status", None) is None and error.__cause__ is not None and seen < 5:
            error, seen = error.__cause__, seen + 1
        status = getattr(error, "status", None)
        status = status if isinstance(status, int) and not isinstance(status, bool) else None
        body = getattr(error, "body", None)
        if isinstance(body, (bytes, bytearray)):
            body = body.decode("utf-8", errors="replace")
        code = message = None
        if isinstance(body, str):
            try:
                import json
                parsed = json.loads(body)
            except ValueError:
                parsed = None
            inner = parsed.get("error") if isinstance(parsed, dict) else None
            if isinstance(inner, dict):
                code = inner.get("code") if isinstance(inner.get("code"), str) else None
                message = inner.get("message") or inner.get("details")
            message = message or body
        return status, code, str(message or error)

    def _notify_api_error(self, endpoint: str, error: Exception):
        """Notify observers about a REST API failure."""
        status, code, message = self._error_detail(error)
        errors = self.errors
        if errors is not None:
            errors.record(endpoint, status, code, message)
        normalized = str(error).lower()
        if any(marker in normalized for marker in ("401", "403", "unauthorized", "forbidden", "signature", "authentication")):
            self.auth_error_count = self.auth_error_count + 1
        for callback in self.api_error_callbacks:
            try:
                callback({
                    'endpoint': endpoint,
                    'error': str(error),
                    'timestamp': time.time(),
                })
            except Exception as callback_error:
                logger.error(f"Error in API error callback: {callback_error}", exc_info=True)

    async def _execute_with_rate_limit(
        self,
        operation: Callable[[], Awaitable[Any]],
        *,
        bucket: str,
        endpoint: str,
        method: str,
        path: str,
        priority: WritePriority = WritePriority.NORMAL,
        max_retries: int = 5,
        initial_delay: float = 1.0,
        max_delay: float = 60.0,
        deadline: Optional[float] = None,
        retry_if: Callable[[Exception], bool] = retryable_rest_error,
        exchange_index: int = 0,
    ) -> Any:
        """Run one authenticated REST operation, reacquiring tokens on each retry."""
        async def _attempt():
            if bucket == "read":
                await self.rate_limiter.acquire_read(
                    endpoint=endpoint,
                    method=method,
                    path=path,
                )
            elif bucket == "write":
                await self.rate_limiter.acquire_write(
                    endpoint=endpoint,
                    method=method,
                    path=path,
                    priority=priority,
                    exchange_index=exchange_index,
                )
            else:
                raise ValueError(f"Unknown rate-limit bucket: {bucket}")

            async with asyncio.timeout(self.rest_request_timeout_seconds):
                return await operation()

        try:
            operation_deadline = time.monotonic() + self.rest_operation_timeout_seconds
            if deadline is not None:
                operation_deadline = min(operation_deadline, deadline)
            # Includes token waits and backoff, not just socket time.
            async with asyncio.timeout_at(operation_deadline):
                if time.monotonic() >= operation_deadline:
                    raise TimeoutError("Kalshi REST operation deadline expired")
                result = await exponential_backoff(
                    _attempt,
                    max_retries=min(max_retries, 3),
                    initial_delay=min(initial_delay, 0.05),
                    max_delay=min(max_delay, 0.5),
                    exceptions=(Exception,),
                    retry_if=retry_if,
                    jitter=True,
                )
        except Exception as e:
            self._notify_api_error(endpoint, e)
            raise
        errors = self.errors
        if errors is not None:
            errors.clear(endpoint)
        return result

    @staticmethod
    def _ws_payload(message: Any) -> Dict[str, Any]:
        """Return nested payload from WebSocket wrappers or SDK response models."""
        if not isinstance(message, dict):
            to_dict = getattr(message, "to_dict", None)
            if callable(to_dict):
                try:
                    message = to_dict()
                except Exception:
                    return {}
            else:
                return {}

        msg = message.get("msg")
        if isinstance(msg, dict):
            return msg
        return message

    @staticmethod
    def _as_dict(value: Any) -> Dict[str, Any]:
        """Normalize SDK model objects / mappings into plain dictionaries."""
        if isinstance(value, dict):
            return value
        to_dict = getattr(value, "to_dict", None)
        if callable(to_dict):
            try:
                normalized = to_dict()
                if isinstance(normalized, dict):
                    return normalized
            except Exception:
                pass
        return {}

    @classmethod
    def _extract_list_payload(cls, message: Any, plural_key: str, singular_key: str) -> List[Dict[str, Any]]:
        """Extract a list from WebSocket payloads with plural/singular shapes."""
        payload = cls._ws_payload(message)
        raw_items = payload.get(plural_key)
        if raw_items is None and singular_key in payload:
            raw_items = [payload.get(singular_key)]
        if not isinstance(raw_items, list):
            return []

        items: List[Dict[str, Any]] = []
        for raw in raw_items:
            item = cls._as_dict(raw)
            if item:
                items.append(item)
        return items
    
    # Market Data Methods
    
    async def get_markets(
        self,
        limit: int = 1000,
        status: Optional[str] = "open",
        series_ticker: Optional[str] = None,
        cursor: Optional[str] = None,
        use_cache: bool = True
    ) -> Dict[str, Any]:
        """
        Get markets via documented REST/SDK path.
        
        Args:
            limit: Number of markets to fetch
            status: Market status filter
            series_ticker: Series ticker filter
            cursor: Pagination cursor (for fetching next page)
            use_cache: Whether to use cached data
            
        Returns:
            Markets data with optional cursor for pagination
        """
        self._update_activity()

        # Check cache first (only if no cursor - cursor means we're paginating)
        if use_cache and series_ticker and not cursor:
            cached_markets = await self.market_cache.get_markets_by_series(series_ticker)
            if cached_markets:
                logger.debug(f"Cache hit: {len(cached_markets)} markets for {series_ticker}")
                return {'markets': cached_markets}

        try:
            async def _get_markets():
                return await self.client.get_markets(
                    limit=limit,
                    status=status or "open",
                    series_ticker=series_ticker,
                    cursor=cursor,
                )

            response = await self._execute_with_rate_limit(
                _get_markets,
                bucket="read",
                endpoint="get_markets",
                method="GET",
                path="/markets",
                max_retries=4,
                initial_delay=1.0,
                max_delay=30.0,
            )

            payload = self._ws_payload(response)
            markets = self._extract_list_payload(payload, "markets", "market")
            for market in markets:
                self.remember_market_shard(market)

            if series_ticker:
                # The SDK's Market model need not expose series_ticker. The
                # server already filtered these rows; retain the request's
                # series as local metadata so the cache can index them.
                markets = [
                    {**market, "series_ticker": market.get("series_ticker") or series_ticker}
                    for market in markets
                ]

            # Cache markets (only if not paginating)
            if not cursor and markets:
                await self.market_cache.set_markets(markets)

            logger.info(f"Fetched {len(markets)} markets" + 
                       (f" (page with cursor)" if cursor else " and cached"))

            result = {'markets': markets}
            if payload.get("cursor"):
                result["cursor"] = payload.get("cursor")

            return result
        except Exception as e:
            logger.error(f"Error getting markets: {e}")
            raise
    
    async def get_series_fee(self, series_ticker: str) -> Dict[str, Any]:
        """Return a series' ``fee_type`` and ``fee_multiplier`` (GET /series/{ticker})."""
        self._update_activity()

        async def _get_series():
            return await self.client.get_series(series_ticker=series_ticker)

        response = await self._execute_with_rate_limit(
            _get_series,
            bucket="read",
            endpoint="get_series",
            method="GET",
            path=f"/series/{series_ticker}",
            max_retries=4,
            initial_delay=1.0,
            max_delay=30.0,
        )
        series = self._as_dict(self._ws_payload(response).get("series")) or {}
        return {
            "fee_type": series.get("fee_type"),
            "fee_multiplier": series.get("fee_multiplier"),
        }

    async def get_event_fee_overrides(self, series_ticker: str) -> Dict[str, Dict[str, Any]]:
        """Return open events of a series that override its fees, by event ticker.

        Events are listed with GET /events; an event overrides its series' fee
        structure when ``fee_type_override`` is set.
        """
        self._update_activity()
        overrides: Dict[str, Dict[str, Any]] = {}
        cursor = None
        while True:
            async def _get_events(cursor=cursor):
                return await self.client.get_events(
                    limit=200, status="open", series_ticker=series_ticker, cursor=cursor,
                )

            response = await self._execute_with_rate_limit(
                _get_events,
                bucket="read",
                endpoint="get_events",
                method="GET",
                path="/events",
                max_retries=4,
                initial_delay=1.0,
                max_delay=30.0,
            )
            payload = self._ws_payload(response)
            for event in self._extract_list_payload(payload, "events", "event"):
                # Either override can be set alone; keep the event for both.
                if event.get("event_ticker") and (
                        event.get("fee_type_override")
                        or event.get("fee_multiplier_override") is not None):
                    overrides[event["event_ticker"]] = {
                        "fee_type_override": event.get("fee_type_override"),
                        "fee_multiplier_override": event.get("fee_multiplier_override"),
                    }
            cursor = payload.get("cursor")
            if not cursor:
                return overrides

    async def get_market(self, ticker: str, use_cache: bool = True) -> Dict[str, Any]:
        """
        Get single market by ticker via documented REST/SDK path.
        
        Args:
            ticker: Market ticker
            use_cache: Whether to use cached data
            
        Returns:
            Market data
        """
        self._update_activity()

        # Check cache first
        if use_cache:
            cached_market = await self.market_cache.get_market(ticker)
            if cached_market:
                self.remember_market_shard(cached_market)
                logger.debug(f"Cache hit: market {ticker}")
                return cached_market

        try:
            async def _get_market():
                return await self.client.get_market(ticker)

            response = await self._execute_with_rate_limit(
                _get_market,
                bucket="read",
                endpoint="get_market",
                method="GET",
                path="/markets/{ticker}",
                max_retries=4,
                initial_delay=1.0,
                max_delay=30.0,
            )
            payload = self._ws_payload(response)
            market = self._as_dict(payload.get("market")) or payload

            if market.get("ticker") and str(market.get("ticker")) != str(ticker):
                raise RuntimeError(
                    f"REST get_market returned ticker {market.get('ticker')} "
                    f"while requesting {ticker}"
                )

            # Cache market
            self.remember_market_shard(market)
            await self.market_cache.set_market(market)

            return market
        except Exception as e:
            logger.error(f"Error getting market {ticker}: {e}")
            cached_market = await self.market_cache.get_market(ticker)
            if cached_market:
                logger.warning(f"Returning cached market for {ticker} after REST read failure")
                return cached_market
            raise
    
    # Trading Methods

    def block_new_entries(self) -> None:
        """Synchronously stop new buys without cancelling in-flight requests."""
        self._entries_blocked = True

    def _blocked_order_result(
        self, action: Optional[str], *, submission_attempted: bool = False
    ) -> Optional[Dict[str, Any]]:
        """Distinguish an unsent order from a blocked retry of an uncertain send."""
        if self._closing:
            reason = "Kalshi client is closing; order submission blocked"
        elif action == "buy" and self._entries_blocked:
            reason = "New entries are blocked; buy order submission blocked"
        else:
            return None
        return {"error": reason, "not_submitted": not submission_attempted}
    
    async def create_order(
        self,
        ticker: str,
        side: str,
        action: str,
        count: int,
        order_type: str = "limit",
        yes_price: Optional[int] = None,
        no_price: Optional[int] = None,
        expiration_ts: Optional[int] = None,
        client_order_id: Optional[str] = None,
        time_in_force: Optional[str] = None,
        post_only: bool = False,
        exchange_index: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Create an order using Kalshi API V2.
        
        V2 API (/portfolio/events/orders):
        - Uses single-book bid/ask sides (bid=buy YES, ask=sell YES)
        - Prices in fixed-point dollars with up to 4 decimals (e.g., "0.6500")
        - Count in fixed-point with 2 decimals (e.g., "10.00")
        - Required fields: time_in_force, self_trade_prevention_type
        
        Side Conversion:
        - yes + buy  → bid (buy YES)
        - yes + sell → ask (sell YES)
        
        Args:
            ticker: Market ticker
            side: "yes" (NO orders are rejected)
            action: "buy" or "sell"
            count: Number of contracts
            order_type: "limit" or "market"
            yes_price: YES limit price in cents, strictly between 0 and 100
            no_price: NO limit price in cents, strictly between 0 and 100
            expiration_ts: Order expiration timestamp (seconds)
            client_order_id: Optional client order ID (UUID4 generated if not provided)
            time_in_force: Optional Kalshi time-in-force override. Use
                "immediate_or_cancel" for latency orders that must not rest.
            post_only: Rest only; never take liquidity. Used for maker exits,
                which are submitted once: a 4xx response is a definitive
                rejection (no order exists) and is returned as not_submitted
                rather than retried into a moving book.
            
        Returns:
            Order response from V2 API, or a blocked-submission error.
            not_submitted is True only when no SDK submission was attempted.

        Raises:
            RuntimeError: Shutdown blocks a retry after an SDK submission was
                attempted; the executor must reconcile the uncertain outcome.
        """
        if side != 'yes':
            return {'error': 'yes_only_entries' if action == 'buy' else 'yes_only_orders',
                    'not_submitted': True}
        blocked = self._blocked_order_result(action)
        if blocked is not None:
            return blocked
        self._update_activity()
        
        from kalshi_python_async.models import CreateOrderV2Request
        
        # Generate UUID4 client_order_id to prevent duplicate fills from network retries
        if client_order_id is None:
            client_order_id = str(uuid.uuid4())
        
        # Convert count to fixed-point string (2 decimals)
        from ..utils.fixed_point import quantity, cents
        count = quantity(count)
        if count <= 0:
            raise ValueError('Order quantity must be positive')
        count_fp = f"{count:.2f}"
        
        # YES buys use bids; YES sells use asks.
        book_side = "bid" if action == "buy" else "ask"
        
        # V2 quotes the YES book; accept an optional complementary quote.
        price_cents = yes_price if yes_price is not None else (
            100 - no_price if no_price is not None else None
        )

        if price_cents is None:
            if order_type == "market":
                # Market order: use aggressive YES-book prices.
                price_cents = 99 if book_side == "bid" else 1
            else:
                raise ValueError("Limit orders require a price")

        price_cents = cents(price_cents, dollars=False)
        if not 0 < price_cents < 100:
            raise ValueError(f"Kalshi V2 order price must be between 0 and 100 YES-book cents, got {price_cents}")
        
        price_dollars = f"{price_cents / 100:.4f}"
        
        # Map order_type to time_in_force, while allowing callers to submit
        # IOC limit orders at their already-validated limit price.
        if time_in_force is None:
            if order_type == "market":
                time_in_force = "immediate_or_cancel"
            else:
                time_in_force = "good_till_canceled"
        
        try:
            resolved_index = await self.resolve_exchange_index(ticker)
            if exchange_index is not None and valid_exchange_index(exchange_index) != resolved_index:
                raise ValueError('Order shard disagrees with market metadata')
            exchange_index = resolved_index
            # Entry groups may be triggered or belong to another shard. Exits
            # must still be able to reduce inventory after a kill switch.
            group_id = await self.group_for_exchange(exchange_index) if action == 'buy' else None
        except Exception as exc:
            return {'error': str(exc), 'not_submitted': True}

        order_request = CreateOrderV2Request(
            ticker=ticker,
            client_order_id=client_order_id,
            side=book_side,  # "bid" or "ask"
            count=count_fp,
            price=price_dollars,  # Fixed-point dollars (4 decimals)
            time_in_force=time_in_force,
            self_trade_prevention_type="taker_at_cross",  # Cancel taker on self-trade
            expiration_time=expiration_ts,  # V2 uses expiration_time not expiration_ts
            post_only=post_only,
            # Exchange-side cap at the held position for immediate exits.
            # Kalshi rejects reduce_only unless time_in_force is IOC, so
            # resting maker exits rely on local quantity reservations.
            reduce_only=action == "sell" and time_in_force == "immediate_or_cancel",
            cancel_order_on_pause=True,  # Cancel if trading paused
            subaccount=self.subaccount,
            order_group_id=group_id,
            exchange_index=exchange_index
        )
        
        submission_attempted = False
        attempt_number = 0
        deadline = (
            self.order_submission_deadline(client_order_id)
            if action == "buy" and self.order_submission_deadline is not None else None
        )

        async def _create_order_v2():
            nonlocal submission_attempted, attempt_number
            # Recheck after every token wait/backoff, immediately before the SDK.
            # Returning normally stops retries; an earlier HTTP attempt may have
            # reached the exchange, so never label that case definitively unsent.
            blocked = self._blocked_order_result(
                action, submission_attempted=submission_attempted
            )
            if blocked is not None:
                return blocked
            tracker = self.latency_tracker
            if tracker:
                try:
                    await tracker.prepare_attempt(client_order_id, attempt_number + 1)
                except Exception:
                    logger.exception('Cannot persist submission timing intent')
                    return {'error': 'latency_intent_persistence_failed',
                            'not_submitted': not submission_attempted}
            validator = self.order_submission_validator
            if validator is not None and action == "buy":
                reason = await validator({
                    "client_order_id": client_order_id, "ticker": ticker,
                    "side": side, "action": action, "count": count,
                    "price": price_cents,
                })
                if reason:
                    return {"error": reason, "not_submitted": not submission_attempted}
            blocked = self._blocked_order_result(action, submission_attempted=submission_attempted)
            if blocked is not None:
                return blocked
            if deadline is not None and time.monotonic() >= deadline:
                return {'error': 'entry_expired', 'not_submitted': True}
            submission_attempted = True
            attempt_number += 1
            request_payload = order_request.to_dict()
            tracker = self.latency_tracker
            if tracker:
                tracker.stage(client_order_id, 'http_attempt_started', attempt=attempt_number)
            try:
                response = await self.client.create_order_v2(**request_payload)
            except Exception as exc:
                if tracker:
                    tracker.stage(client_order_id, 'http_attempt_failed',
                                  attempt=attempt_number, error_type=type(exc).__name__)
                status = http_status(exc)
                if status == 429:
                    # Explicit throttling confirms this attempt was rejected.
                    submission_attempted = False
                    raise
                if status is not None and 400 <= status < 500 and status not in (408, 409):
                    submission_attempted = False
                    return {'error': f'order_rejected_{status}: {getattr(exc, "body", None) or exc}',
                            'not_submitted': True, 'rejected': True}
                # A disconnect, timeout, conflict or server failure does not
                # establish that no order exists. Never replay this POST here.
                raise SubmissionUncertain(f"Reconcile Kalshi order {client_order_id}") from exc
            if tracker:
                tracker.stage(client_order_id, 'http_response_received', attempt=attempt_number)
            return response
        
        try:
            response = await self._execute_with_rate_limit(
                _create_order_v2,
                bucket="write",
                endpoint="create_order_v2",
                exchange_index=exchange_index,
                method="POST",
                path="/portfolio/events/orders",
                priority=WritePriority.URGENT if action == "sell" else WritePriority.ENTRY,
                # A resting maker exit is optional: never retry it into a moving
                # book. The bot falls back to an immediate exit instead.
                max_retries=0 if post_only else 5,
                initial_delay=2.0,
                max_delay=120.0,
                deadline=deadline,
                retry_if=lambda error: http_status(error) == 429,
            )

            if isinstance(response, dict) and "error" in response:
                if response.get("not_submitted") is False:
                    # Raise outside backoff so shutdown does not retry this
                    # error, and the executor retains the uncertain order.
                    raise RuntimeError(
                        f"{response['error']}; earlier HTTP attempt has an uncertain outcome"
                    )
                return response

            logger.info(
                f"✓ Order created: {ticker} {book_side} {count_fp} @ "
                f"{price_dollars} (client_order_id: {client_order_id})"
            )
            result = response.to_dict()
            order = self._as_dict(result.get('order')) or result
            if order.get('order_id'):
                self.restore_order_route({**order, 'ticker': ticker, 'exchange_index': exchange_index})
            return result
        except Exception as e:
            logger.error(f"Error creating order (client_order_id: {client_order_id}): {e}")
            if not submission_attempted:
                return {'error': 'entry_expired' if deadline is not None and time.monotonic() >= deadline
                        else f'order_not_submitted: {type(e).__name__}', 'not_submitted': True}
            if isinstance(e, TimeoutError):
                raise SubmissionUncertain(f"Timed out submitting Kalshi order {client_order_id}") from e
            raise
    
    async def cancel_order(self, order_id: str) -> Dict[str, Any]:
        """Cancel an order with rate limiting and exponential backoff."""
        self._update_activity()
        index = await self.order_exchange_index(order_id)

        async def _cancel_order():
            return await self.client.cancel_order_v2(
                order_id=order_id, subaccount=self.subaccount, exchange_index=index)
        
        try:
            response = await self._execute_with_rate_limit(
                _cancel_order,
                bucket="write",
                endpoint="cancel_order_v2",
                exchange_index=index,
                method="DELETE",
                path="/portfolio/events/orders/{order_id}",
                priority=WritePriority.URGENT,
                max_retries=5,
                initial_delay=2.0,
                max_delay=120.0,
            )
            
            logger.info(f"Order cancelled: {order_id}")
            return response.to_dict()
        except Exception as e:
            logger.error(f"Error cancelling order {order_id}: {e}")
            raise
    
    async def get_orders(
        self,
        ticker: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 100
    ) -> Dict[str, Any]:
        """Get all matching orders, using limit as the page size."""
        self._update_activity()
        try:
            async def _get_orders(cursor):
                return await self.client.get_orders(
                    ticker=ticker,
                    status=status,
                    limit=limit,
                    cursor=cursor,
                    subaccount=self.subaccount,
                )

            orders = await self._get_portfolio_pages("orders", _get_orders)

            for order in orders:
                self.remember_market_shard(order)
                order_id = order.get("order_id") or order.get("id")
                if order_id:
                    self.orders_by_id[str(order_id)] = order

            return {"orders": orders}
        except Exception as e:
            logger.error(f"Error getting orders: {e}")
            raise

    async def _get_portfolio_pages(
        self, collection: str, fetch: Callable[[Optional[str]], Awaitable[Any]]
    ) -> List[Dict[str, Any]]:
        cursor = None
        seen_cursors = set()
        rows = []

        async def fetch_page():
            return await fetch(cursor)

        while True:
            response = await self._execute_with_rate_limit(
                fetch_page,
                bucket="read",
                endpoint=f"get_{collection}",
                method="GET",
                path=f"/portfolio/{collection}",
                max_retries=4,
                initial_delay=1.0,
                max_delay=30.0,
            )
            payload = self._as_dict(response)
            page = payload.get(collection)
            if not isinstance(page, list):
                raise RuntimeError(f"Malformed {collection} response: expected a list")
            for item in page:
                row = self._as_dict(item)
                if not row:
                    raise RuntimeError(f"Malformed {collection} response: invalid row")
                rows.append(row)

            cursor = payload.get("cursor")
            if cursor is None or cursor == "":
                return rows
            if not isinstance(cursor, str):
                raise RuntimeError(f"Malformed {collection} response: cursor must be a string")
            if cursor in seen_cursors:
                raise RuntimeError(f"Malformed {collection} response: repeated cursor")
            seen_cursors.add(cursor)
    
    async def get_order(self, order_id: str) -> Dict[str, Any]:
        """Get single order by ID via documented REST/SDK path."""
        self._update_activity()
        try:
            async def _get_order():
                return await self.client.get_order(order_id)

            response = await self._execute_with_rate_limit(
                _get_order,
                bucket="read",
                endpoint="get_order",
                method="GET",
                path="/portfolio/orders/{order_id}",
                max_retries=4,
                initial_delay=1.0,
                max_delay=30.0,
            )
            payload = self._ws_payload(response)
            order = self._as_dict(payload.get("order")) or payload
            self.remember_market_shard(order)
            found_order_id = order.get("order_id") or order.get("id")
            if found_order_id:
                self.orders_by_id[str(found_order_id)] = order
            return order
        except Exception as e:
            logger.error(f"Error getting order {order_id}: {e}")
            raise

    async def get_queue_positions(
        self,
        market_tickers: Optional[List[str]] = None,
        event_ticker: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Get price-time queue positions for the account's resting orders."""
        self._update_activity()
        ticker_filter = ",".join(dict.fromkeys(market_tickers or [])) or None

        async def _get_queue_positions():
            return await self.client.get_order_queue_positions(
                market_tickers=ticker_filter,
                event_ticker=event_ticker,
                subaccount=self.subaccount,
            )

        try:
            response = await self._execute_with_rate_limit(
                _get_queue_positions,
                bucket="read",
                endpoint="get_order_queue_positions",
                method="GET",
                path="/portfolio/orders/queue_positions",
                max_retries=3,
                initial_delay=0.5,
                max_delay=5.0,
            )
            return {
                "queue_positions": self._extract_list_payload(
                    response, "queue_positions", "queue_position"
                )
            }
        except Exception as e:
            logger.error(f"Error getting resting-order queue positions: {e}")
            raise
    
    # Portfolio Methods

    async def get_user_data_timestamp(self) -> Dict[str, Any]:
        """Return Kalshi's validation watermark for user-data REST views."""
        self._update_activity()
        try:
            async def _get_user_data_timestamp():
                return await self.client.get_user_data_timestamp()

            response = await self._execute_with_rate_limit(
                _get_user_data_timestamp,
                bucket="read",
                endpoint="get_user_data_timestamp",
                method="GET",
                path="/exchange/user_data_timestamp",
                max_retries=3,
                initial_delay=0.5,
                max_delay=5.0,
            )
            payload = self._as_dict(response)
            as_of_time = payload.get("as_of_time")
            # The SDK model holds a datetime; the exchange JSON carries a string.
            if isinstance(as_of_time, datetime):
                as_of_time = parse_timestamp(as_of_time).isoformat()
            if not isinstance(as_of_time, str) or not as_of_time.strip():
                raise RuntimeError(
                    "Malformed user-data timestamp response: missing as_of_time"
                )
            return {"as_of_time": as_of_time}
        except Exception as e:
            logger.error(f"Error getting user-data timestamp: {e}")
            raise
    
    async def get_balance(self, exchange_index: Optional[int] = None) -> Dict[str, Any]:
        """Get account balance via documented REST/SDK path."""
        self._update_activity()
        try:
            async def _get_balance():
                return await self.client.get_balance(
                    subaccount=self.subaccount,
                    **({'exchange_index': valid_exchange_index(exchange_index)}
                       if exchange_index is not None else {}),
                )

            response = await self._execute_with_rate_limit(
                _get_balance,
                bucket="read",
                endpoint="get_balance",
                method="GET",
                path="/portfolio/balance",
                max_retries=3,
                initial_delay=1.0,
                max_delay=20.0,
            )
            payload = self._ws_payload(response)
            balance = self._as_dict(payload.get("balance")) or payload
            if exchange_index is None:
                # Restricted keys omit the breakdown; query known shards explicitly.
                cash = shard_cash(balance)
                if cash is None:
                    cash = {}
                for index in set(self.market_shards.values()) - cash.keys():
                    scoped = await self.get_balance(exchange_index=index)
                    cents = Decimal(str(scoped['balance']))
                    if not cents.is_finite() or cents < 0:
                        raise ValueError('Invalid scoped Kalshi balance')
                    cash[index] = float(cents / 100)
                balance['shard_cash_dollars'] = cash
            return balance
        except Exception as e:
            logger.error(f"Error getting balance: {e}")
            raise
    
    async def get_positions(self, ticker: Optional[str] = None) -> Dict[str, Any]:
        """Get all position pages, failing closed before applying a local filter."""
        self._update_activity()
        try:
            cursor = None
            seen_cursors = set()
            positions = []

            async def _get_positions():
                return await self.client.get_positions(
                    cursor=cursor,
                    subaccount=self.subaccount,
                )

            while True:
                response = await self._execute_with_rate_limit(
                    _get_positions,
                    bucket="read",
                    endpoint="get_positions",
                    method="GET",
                    path="/portfolio/positions",
                    max_retries=4,
                    initial_delay=1.0,
                    max_delay=30.0,
                )
                page_positions, cursor = self._parse_positions_page(response)
                positions.extend(page_positions)
                if not cursor:
                    break
                if cursor in seen_cursors:
                    raise RuntimeError("Malformed positions response: repeated cursor")
                seen_cursors.add(cursor)

            if ticker:
                positions = [
                    pos for pos in positions
                    if (pos.get("ticker") or pos.get("market_ticker")) == ticker
                ]
            return {"positions": positions}
        except Exception as e:
            logger.error(f"Error getting positions: {e}")
            raise

    @classmethod
    def _parse_positions_page(cls, response: Any) -> tuple[List[Dict[str, Any]], Optional[str]]:
        """Validate REST positions without the streaming helpers' lossy defaults."""
        payload = cls._as_dict(response)
        rows = payload.get("market_positions")
        if not isinstance(rows, list):
            raise RuntimeError("Malformed positions response: expected a positions list")

        cursor = payload.get("cursor")
        if cursor is not None and not isinstance(cursor, str):
            raise RuntimeError("Malformed positions response: cursor must be a string")

        positions = []
        for index, raw in enumerate(rows):
            row = cls._as_dict(raw)
            legacy_fields = {"position", "yes_position", "no_position", "market_ticker"}
            if legacy_fields.intersection(row):
                raise RuntimeError(
                    f"Malformed positions response: row {index} uses unsupported legacy fields"
                )
            ticker = row.get("ticker")
            if not isinstance(ticker, str) or not ticker.strip():
                raise RuntimeError(f"Malformed positions response: row {index} has no valid ticker")
            if "position_fp" not in row:
                raise RuntimeError(f"Malformed positions response: row {index} has no quantity")
            quantity = row["position_fp"]
            try:
                valid = (
                    isinstance(quantity, (str, int, float, Decimal))
                    and not isinstance(quantity, bool)
                    and Decimal(str(quantity)).is_finite()
                )
            except InvalidOperation:
                valid = False
            if not valid:
                raise RuntimeError(f"Malformed positions response: row {index} has invalid quantity")
            positions.append(row)
        return positions, cursor
    
    async def get_fills(
        self,
        ticker: Optional[str] = None,
        order_id: Optional[str] = None,
        limit: int = 100
    ) -> Dict[str, Any]:
        """Get all matching fills, using limit as the page size."""
        self._update_activity()
        try:
            async def _get_fills(cursor):
                return await self.client.get_fills(
                    ticker=ticker,
                    order_id=order_id,
                    limit=limit,
                    cursor=cursor,
                    subaccount=self.subaccount,
                )

            return {"fills": await self._get_portfolio_pages("fills", _get_fills)}
        except Exception as e:
            logger.error(f"Error getting fills: {e}")
            raise

    async def get_order_group(self) -> Dict[str, Any]:
        """Fetch this strategy's exchange-native order-group circuit breaker."""
        if not self.order_group_id:
            raise RuntimeError("KALSHI_ORDER_GROUP_ID is not configured")

        async def _get():
            return await self.client.get_order_group(
                self.order_group_id, subaccount=self.subaccount
            )

        response = await self._execute_with_rate_limit(
            _get, bucket="read", endpoint="get_order_group", method="GET",
            path="/portfolio/order_groups/{order_group_id}", max_retries=3,
            initial_delay=0.5, max_delay=5.0,
        )
        state = self._as_dict(response)
        if "is_auto_cancel_enabled" not in state:
            raise RuntimeError("Malformed order-group response")
        valid_exchange_index(state.get('exchange_index'))
        self.order_group_state = {
            **state,
            "order_group_id": self.order_group_id,
            "subaccount": self.subaccount,
        }
        return dict(self.order_group_state)

    async def trigger_order_group(self) -> None:
        """Trigger Kalshi's group kill switch, cancelling all resting orders."""
        if not self.order_group_id:
            raise RuntimeError("KALSHI_ORDER_GROUP_ID is not configured")

        state = self.order_group_state or await self.get_order_group()
        index = valid_exchange_index(state.get('exchange_index'))
        async def _trigger():
            return await self.client.trigger_order_group(
                self.order_group_id, subaccount=self.subaccount, exchange_index=index, body={}
            )

        await self._execute_with_rate_limit(
            _trigger, bucket="write", endpoint="trigger_order_group", method="POST",
            path="/portfolio/order_groups/{order_group_id}/trigger", priority=WritePriority.URGENT,
            max_retries=3, initial_delay=0.5, max_delay=5.0,
        )
        self.order_group_state["is_auto_cancel_enabled"] = False

    async def cancel_all_resting_orders(self) -> Dict[str, Any]:
        """Best-effort explicit cancellation in addition to the group trigger."""
        response = await self.get_orders(status="resting", limit=1000)
        cancelled, failed = [], []
        for order in response.get("orders", []):
            order_id = order.get("order_id") or order.get("id")
            if not order_id:
                continue
            try:
                await self.cancel_order(str(order_id))
                cancelled.append(str(order_id))
            except Exception as exc:
                failed.append({"order_id": str(order_id), "error": str(exc)})
        return {"cancelled": cancelled, "failed": failed}
    
    # WebSocket Subscription Methods
    
    def on_orderbook_update(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for orderbook updates."""
        self.orderbook_callbacks.append(callback)
    
    def on_order_update(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for order updates."""
        self.order_callbacks.append(callback)
    
    def on_fill(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for fill notifications."""
        self.fill_callbacks.append(callback)
    
    def on_trade(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for trade updates."""
        self.trade_callbacks.append(callback)

    def on_market_update(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for market lifecycle updates."""
        self.market_callbacks.append(callback)
    
    async def subscribe_orderbook(self, tickers: List[str]):
        """
        Subscribe to orderbook updates via WebSocket.
        
        Args:
            tickers: List of market tickers to subscribe to
        """
        if not tickers:
            logger.warning("No tickers provided for orderbook subscription")
            return
        
        if not self.stream_ws.websocket:
            raise RuntimeError("Kalshi streaming WebSocket is not connected")
        
        logger.info(f"Subscribing to {len(tickers)} orderbook updates via Kalshi WebSocket")
        await self.stream_ws.subscribe_orderbook(tickers)

    def _request_orderbook_resync(self, ticker: str):
        """Schedule a fresh orderbook snapshot after an incremental seq gap.

        One gap resyncs every book on its subscription, so requests are
        coalesced into one get_snapshot message per subscription.
        """
        manager = self.orderbook_manager
        sid = manager.sid_for(ticker) if hasattr(manager, "sid_for") else None
        pending = self._pending_resyncs.setdefault(sid, set())
        first = not pending
        pending.add(ticker)
        if not first:
            return
        try:
            task = asyncio.create_task(self._flush_orderbook_resync(sid))
            task.add_done_callback(self._log_background_task_result)
        except RuntimeError as e:
            self._pending_resyncs.pop(sid, None)
            logger.error(f"Could not schedule orderbook snapshot resync for {ticker}: {e}")

    async def _flush_orderbook_resync(self, sid: Optional[int]):
        # Yield once so the rest of the same gap's books join this request.
        await asyncio.sleep(0)
        tickers = sorted(self._pending_resyncs.pop(sid, set()))
        if tickers:
            await self._send_snapshot_request(tickers, sid)

    @staticmethod
    def _snapshot_retry_delay(attempts: int) -> float:
        return min(SNAPSHOT_RETRY_BASE_SECONDS * 2 ** max(attempts - 1, 0),
                   SNAPSHOT_RESPONSE_TIMEOUT_SECONDS)

    async def _send_snapshot_request(self, tickers: List[str], sid: Optional[int]):
        """Send one get_snapshot and track each book until its snapshot arrives."""
        now = time.monotonic()
        backlogged = getattr(self.stream_ws, "market_subscription_backlogged", False) is True
        for ticker in tickers:
            state = self._snapshot_recovery.setdefault(ticker, {"attempts": 0})
            if not backlogged:
                state["attempts"] += 1
            state["deadline"] = now + (
                SNAPSHOT_WATCHDOG_INTERVAL_SECONDS if backlogged else SNAPSHOT_RESPONSE_TIMEOUT_SECONDS
            )
        self._ensure_snapshot_watchdog()
        if backlogged:
            # A snapshot sent into the same overloaded queue can be dropped
            # again. Preserve the retry budget until there is room to dispatch it.
            return
        try:
            sent = await self.stream_ws.request_orderbook_snapshot(tickers, sid=sid)
        except Exception as e:
            logger.error(f"Orderbook snapshot request failed for {len(tickers)} markets: {e}")
            sent = False
        if sent is False:
            self._defer_snapshot_retry(tickers)

    def _defer_snapshot_retry(self, tickers: List[str]):
        """Retry unsent or rejected requests after a backoff, not the full timeout."""
        now = time.monotonic()
        for ticker in tickers:
            state = self._snapshot_recovery.get(ticker)
            if state is not None:
                state["deadline"] = now + self._snapshot_retry_delay(state["attempts"])

    def _handle_snapshot_rejected(self, tickers: List[str]):
        logger.warning(f"Kalshi rejected orderbook snapshot request for {len(tickers)} markets")
        self._defer_snapshot_retry(tickers)

    def _ensure_snapshot_watchdog(self):
        task = self._snapshot_watchdog_task
        if task is None or task.done():
            self._snapshot_watchdog_task = asyncio.create_task(self._snapshot_watchdog())
            self._snapshot_watchdog_task.add_done_callback(self._log_background_task_result)

    async def _snapshot_watchdog(self):
        while self._snapshot_recovery and not self._closing:
            await asyncio.sleep(SNAPSHOT_WATCHDOG_INTERVAL_SECONDS)
            await self._check_snapshot_recovery()

    async def _check_snapshot_recovery(self):
        """Retry overdue snapshot requests; rebuild the stream once retries run out."""
        manager = self.orderbook_manager
        desired = getattr(self.stream_ws, "desired_tickers", None)
        backlogged = getattr(self.stream_ws, "market_subscription_backlogged", False) is True
        now = time.monotonic()
        due: Dict[Any, List[str]] = {}
        exhausted = []
        for ticker, state in list(self._snapshot_recovery.items()):
            if manager.is_ready(ticker) or (desired is not None and ticker not in desired):
                self._snapshot_recovery.pop(ticker, None)
            elif not backlogged and now >= state["deadline"]:
                if state["attempts"] >= SNAPSHOT_MAX_ATTEMPTS:
                    exhausted.append(ticker)
                else:
                    sid = manager.sid_for(ticker) if hasattr(manager, "sid_for") else None
                    due.setdefault(sid, []).append(ticker)
        if exhausted:
            logger.error(
                f"No orderbook snapshot after {SNAPSHOT_MAX_ATTEMPTS} requests for "
                f"{', '.join(sorted(exhausted))}; reconnecting the Kalshi stream"
            )
            self._snapshot_recovery.clear()
            await self._restart_stream()
            return
        for sid, tickers in due.items():
            await self._send_snapshot_request(sorted(tickers), sid)

    async def _restart_stream(self):
        """Drop the stream; the stream loop reconnects and resubscribes."""
        if self._closing or not self.connected:
            return
        try:
            await self.stream_ws.close()
        except Exception as e:
            logger.error(f"Error closing Kalshi stream for snapshot recovery: {e}")

    @staticmethod
    def _log_background_task_result(task: asyncio.Task):
        """Log exceptions from background WebSocket helper tasks."""
        try:
            task.result()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"Background WebSocket helper failed: {e}", exc_info=True)
    
    def _handle_orderbook_update(self, update: Dict[str, Any]):
        """
        Handle orderbook update from WebSocket.
        This method is called by the streaming WebSocket when snapshots/deltas arrive.
        
        Args:
            update: Orderbook update data from WebSocket
        """
        try:
            msg = update.get('msg') if isinstance(update.get('msg'), dict) else update
            ticker = msg.get('market_ticker') or msg.get('ticker')
            if not ticker:
                logger.warning("Received orderbook update without ticker")
                return
            
            # Trigger registered callbacks
            for callback in self.orderbook_callbacks:
                try:
                    callback(update)
                except Exception as e:
                    logger.error(f"Error in orderbook callback: {e}")
            if ticker in self._snapshot_recovery and self.orderbook_manager.is_ready(ticker):
                self._snapshot_recovery.pop(ticker, None)

            if self.event_recorder and self.capture_orderbooks:
                raw_type = str(update.get("type") or "orderbook")
                event_type = (
                    raw_type if raw_type.startswith("kalshi_")
                    else f"kalshi_{raw_type}"
                )
                self.event_recorder.capture_nowait(
                    event_type=event_type, source="kalshi", payload=update,
                    normalized={
                        "type": raw_type, "seq": update.get("seq"),
                        "msg": msg,
                    },
                )

            logger.debug(f"Processed orderbook update for {ticker}")
            
        except Exception as e:
            logger.error(f"Error handling orderbook update: {e}")

    def _handle_order_update(self, update: Dict[str, Any]):
        """Dispatch streaming order updates to registered callbacks."""
        payload = self._ws_payload(update)
        order = payload.get("order") if isinstance(payload.get("order"), dict) else payload
        if isinstance(order, dict):
            order_id = order.get("order_id") or order.get("id")
            if order_id:
                # Sparse stream updates must not erase a durable routing key.
                self.orders_by_id[str(order_id)] = {**self.orders_by_id.get(str(order_id), {}), **order}
        if self.event_recorder:
            self.event_recorder.capture_nowait(
                event_type="kalshi_order_update", source="kalshi",
                payload=update, normalized={"type": "order", "msg": order},
            )

        for callback in self.order_callbacks:
            try:
                callback(update)
            except Exception as e:
                logger.error(f"Error in order callback: {e}")

    def _handle_fill_update(self, update: Dict[str, Any]):
        """Dispatch streaming fill updates to registered callbacks."""
        update = {**update, '_latency_received': {
            'wall_time': time.time(), 'monotonic_ns': time.monotonic_ns(),
        }}
        payload = self._ws_payload(update)
        fill = payload.get("fill") if isinstance(payload.get("fill"), dict) else payload
        if isinstance(fill, dict) and fill:
            self.fills.append(dict(fill))
            if len(self.fills) > self.max_cached_fills:
                self.fills = self.fills[-self.max_cached_fills:]
        if self.event_recorder:
            self.event_recorder.capture_nowait(
                event_type="kalshi_fill_update", source="kalshi",
                payload=update, normalized={"type": "fill", "msg": fill},
            )

        for callback in self.fill_callbacks:
            try:
                callback(update)
            except Exception as e:
                logger.error(f"Error in fill callback: {e}")

    def _handle_trade_update(self, update: Dict[str, Any]):
        """Dispatch streaming trade updates to registered callbacks."""
        for callback in self.trade_callbacks:
            try:
                callback(update)
            except Exception as e:
                logger.error(f"Error in trade callback: {e}")

    def _handle_market_update(self, update: Dict[str, Any]):
        """Dispatch market lifecycle updates without mixing in ticker messages."""
        if update.get("type") != "market_lifecycle_v2":
            return
        relevant = self.market_update_filter
        if relevant is not None:
            payload = self._ws_payload(update)
            ticker = payload.get("market_ticker") or payload.get("ticker")
            if ticker and not relevant(str(ticker)):
                self.market_updates_ignored += 1
                return
        self.remember_market_shard(self._ws_payload(update))
        for callback in self.market_callbacks:
            try:
                callback(update)
            except Exception as e:
                logger.error(f"Error in market callback: {e}")

    async def subscribe_orders(self):
        """Subscribe to order updates."""
        if not self.stream_ws.websocket:
            raise RuntimeError("Kalshi streaming WebSocket is not connected")
        await self.stream_ws.subscribe_orders()
        self._orders_subscribed = True
    
    async def subscribe_fills(self):
        """Subscribe to fill notifications."""
        if not self.stream_ws.websocket:
            raise RuntimeError("Kalshi streaming WebSocket is not connected")
        await self.stream_ws.subscribe_fills()
        self._fills_subscribed = True

    async def subscribe_market_lifecycle(self):
        """Subscribe to exchange market lifecycle events."""
        if not self.stream_ws.websocket:
            raise RuntimeError("Kalshi streaming WebSocket is not connected")
        await self.stream_ws.subscribe_market_lifecycle()
        self._market_lifecycle_subscribed = True

    async def get_exchange_status(self) -> Dict[str, Any]:
        """Return whether exchange state changes and trading are currently allowed."""
        response = await self._execute_with_rate_limit(
            self.exchange_api.get_exchange_status,
            bucket="read", endpoint="get_exchange_status", method="GET",
            path="/exchange/status",
        )
        return self._as_dict(response)

    async def get_exchange_schedule(self) -> Dict[str, Any]:
        """Return standard exchange hours and scheduled maintenance windows."""
        response = await self._execute_with_rate_limit(
            self.exchange_api.get_exchange_schedule,
            bucket="read", endpoint="get_exchange_schedule", method="GET",
            path="/exchange/schedule",
        )
        return self._as_dict(response)

    # Rate Limiting and Statistics
    
    def get_rate_limit_stats(self) -> dict:
        """
        Get rate limiter statistics.
        
        Returns:
            Dictionary with rate limit statistics
        """
        return self.rate_limiter.get_stats()
    
    # Batch Order Operations
    
    async def queue_order(self, order_params: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Queue an order for batch execution.
        
        Args:
            order_params: Order parameters (ticker, side, action, count, etc.)

        Returns:
            None when queued, or a definitively-unsent error when blocked.
        """
        async with self.order_queue_lock:
            blocked = self._blocked_order_result(order_params.get('action'))
            if blocked is not None:
                return blocked
            self.order_queue.append(order_params)
            logger.debug(f"Queued order: {order_params.get('ticker')} (queue size: {len(self.order_queue)})")

    async def discard_queued_entries(self) -> List[Dict[str, Any]]:
        """Remove queued buys and return their requests for executor cleanup."""
        async with self.order_queue_lock:
            removed = [order for order in self.order_queue if order.get('action') == 'buy']
            self.order_queue[:] = [
                order for order in self.order_queue if order.get('action') != 'buy'
            ]
            return removed
    
    async def flush_order_queue(self) -> List[Dict[str, Any]]:
        """
        Flush order queue and execute all pending orders in batch.
        
        Returns:
            List of order responses
        """
        async with self.order_queue_lock:
            if not self.order_queue:
                return []
            
            # Get orders to process
            orders_to_process = self.order_queue.copy()
            self.order_queue.clear()
        
        logger.info(f"Flushing {len(orders_to_process)} orders in batch")
        
        # Execute orders concurrently (respecting rate limits)
        results = []
        for order_params in orders_to_process:
            try:
                result = await self.create_order(**order_params)
                if isinstance(result, dict):
                    result['_request_client_order_id'] = order_params.get('client_order_id')
                results.append(result)
            except Exception as e:
                logger.error(f"Error executing batch order: {e}")
                results.append({'error': str(e), 'params': order_params,
                                'submission_uncertain': isinstance(e, SubmissionUncertain)})
        
        logger.info(f"Batch execution complete: {len(results)} orders processed")
        return results
    
    async def close(self):
        """Close persistent connection gracefully."""
        logger.info("Closing Kalshi persistent connection...")

        # Stop new submissions before yielding. The executor owns awaiting any
        # already-started HTTP requests; closing must never flush queued trades.
        self.block_new_entries()
        self._closing = True
        self.connected = False

        async with self.order_queue_lock:
            if self.order_queue:
                logger.warning(
                    "Discarding %d queued orders without submission during shutdown",
                    len(self.order_queue),
                )
                self.order_queue.clear()

        async with self.connection_lock:
            if self._snapshot_watchdog_task:
                self._snapshot_watchdog_task.cancel()
                try:
                    await self._snapshot_watchdog_task
                except asyncio.CancelledError:
                    pass
            # Cancel heartbeat
            if self.heartbeat_task:
                self.heartbeat_task.cancel()
                try:
                    await self.heartbeat_task
                except asyncio.CancelledError:
                    pass

            await self.stream_ws.close()
            if self.stream_ws_task:
                self.stream_ws_task.cancel()
                try:
                    await self.stream_ws_task
                except asyncio.CancelledError:
                    pass

            # The generated SDK owns an aiohttp session independently of the
            # streaming WebSocket. It must be closed even when connect() fails
            # before self.connected becomes true.
            sdk_close = getattr(self.client, "close", None)
            if sdk_close is not None:
                await sdk_close()
            
            # Log cache statistics
            market_stats = self.market_cache.get_stats()
            logger.info(f"Market cache stats: {market_stats}")
            
            logger.info("✓ Kalshi connection closed gracefully")
