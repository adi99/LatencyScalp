"""Polymarket trading behind the ``KalshiAsyncClient`` surface the executor uses.

The executor, ledger and reconciliation already handle orders, fills and
positions exactly once and fail closed. This client lets them trade Polymarket
unchanged by speaking their payload shapes (Kalshi's documented user-fill and
order formats) for ``PM-`` tickers.

How Polymarket differs, and how it is handled:

- **Orders.** Every order is a share-sized limit order signed with the official
  SDK. Exits post as FAK (fill what is available at the limit or better, kill
  the rest). Entries post as GTD and their unfilled remainder is cancelled at
  once: a FAK BUY targets collateral, not shares, so at better prices it would
  fill more shares than reserved. The GTD expiry bounds the remainder if a
  cancel fails. Maker exits are post-only GTD sells; the CLOB's GTD minimum is
  three minutes, so this client cancels them itself at the requested
  ``expiration_ts``. A definitive rejection (``fak_not_filled``,
  ``post_only_would_cross``, no balance, ...) creates no order and is reported
  as ``not_submitted``.
- **Sports delay.** Marketable sports orders can come back ``delayed`` and match
  after the market's ``secondsDelay``. The order stays pending until order or
  trade events (or polling) show it finished. An entry's remainder is
  cancelled only once the delay is over, never during it.
- **Settlement.** A match is not final until it is mined and confirmed on
  Polygon, and can still fail. A fill is delivered to the executor only when
  its trade reaches ``fill_status`` (``CONFIRMED`` by default), so the ledger
  never books a trade that later fails, and exits only sell settled shares.
  An order's terminal update, carrying its exact confirmed fill count, follows
  once every trade of the order is confirmed or failed.
- **Reconciliation watermark.** ``get_user_data_timestamp`` reports a time
  before any unsettled trade, pending order, or fill delivered within
  ``settle_grace_seconds`` (Data API positions trail settlement), so a
  snapshot taken mid-settlement is classified as expected lag, not divergence.

https://docs.polymarket.com/trading/place-orders
https://docs.polymarket.com/concepts/order-lifecycle
"""

from __future__ import annotations

import asyncio
import re
import time
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, List, Optional, Set

from src.strategy.settlement import resolved_position_row
from src.utils.logger import get_logger
from src.utils.provider_errors import ROUTINE_CODES, ProviderErrorLog, explain_polymarket
from src.venues.tickers import asset_id_for, is_polymarket_order_id, polymarket_ticker

logger = get_logger(__name__)

TERMINAL_TRADE_STATUSES = frozenset({"CONFIRMED", "FAILED"})
# CLOB order statuses that can still match.
OPEN_ORDER_STATUSES = frozenset({"LIVE", "DELAYED"})
# CLOB order statuses that can no longer match; UNMATCHED only for FAK/FOK (see _rests).
CLOSED_ORDER_STATUSES = frozenset({
    "MATCHED", "CANCELED", "CANCELLED", "UNMATCHED", "INVALID", "EXPIRED", "CANCELED_MARKET_RESOLVED",
})
# Order types whose unfilled amount is killed rather than placed on the book.
KILLED_ORDER_TYPES = frozenset({"FAK", "FOK"})
DELIVERY_STATUSES = {"CONFIRMED": frozenset({"CONFIRMED"}), "MINED": frozenset({"MINED", "CONFIRMED"})}
CENT = Decimal("0.01")
# Clock skew allowed between a submission and the CLOB's record of its order.
ADOPT_SLACK_SECONDS = 5.0
# How often settled orders and trades are dropped from memory.
PRUNE_INTERVAL_SECONDS = 60.0
# The CLOB's below-minimum rejection: "Size (3) lower than the minimum: 5".
MIN_SIZE_IN_ERROR = re.compile(r"lower than the minimum:\s*([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)
# Default entry pause per exchange restriction when the server gives no
# Retry-After. A restart is followed by two minutes of post-only mode, in which
# only post-only orders are accepted; cancel-only and unannounced 503s are
# re-probed after 30s by the next entry.
RESTRICTION_PAUSE_SECONDS = {
    "restricted_restarting": 10.0,
    "restricted_post_only": 120.0,
    "restricted_cancel_only": 30.0,
    "unavailable": 30.0,
    "restricted_rate_limited": 5.0,
    "rate_limited": 5.0,
}
# GTD expiration of entries and maker exits: a backstop only, as this client
# cancels entry remainders at once and maker exits at their expiration_ts.
# The CLOB requires at least 180s by its own clock and expires orders 60s early;
# 300s tolerates two minutes of clock skew and leaves a ~4 minute lifetime.
ENTRY_EXPIRATION_SECONDS = 300
# Upper bound on one order post or cancel. The SDK alone waits up to 5s to
# connect and 10s to read, and Cloudflare queues throttled requests rather than
# refusing them; exits for both venues share one worker, so a stalled post must
# not hold up a stop loss. A post that times out has an uncertain outcome.
ORDER_TIMEOUT_SECONDS = 3.0
CANCEL_TIMEOUT_SECONDS = 3.0
# Order heartbeats: the CLOB cancels every open order of the account if none
# arrives for 10 seconds (checked every 5), so a dead bot leaves no resting
# entry remainder or maker exit behind. Polymarket asks for one every 5s.
HEARTBEAT_INTERVAL_SECONDS = 5.0
# 400 rejections that are market facts (no match, sports delay, market not
# open), not account faults; identified by Polymarket's documented messages.
ROUTINE_REJECTIONS = ROUTINE_CODES["polymarket"] | {"market_not_ready"}
# The same refusals as the SDK names them when the CLOB answers 200 with an
# error, so both paths report one reason.
SDK_REJECTION_CODES = {"fak_unmatched": "fak_not_filled", "fok_unfilled": "fok_not_filled",
                       "crosses_book": "post_only_would_cross"}


def _definitive_rejection(error: BaseException) -> Optional[tuple[str, bool]]:
    """``(reason, expected)`` when a failed order post certainly created no order.

    The SDK raises ``RequestRejectedError`` (with the HTTP ``status``) when the
    CLOB answers with an error, and ``RateLimitError`` for 429. Per Polymarket's
    error reference these are refusals, not unknown outcomes: 4xx (bad order,
    balance/allowance, closed-only, auth, 425 engine restarting, 429), 503
    (cancel-only / post-only / trading disabled) and 500 "order timed out"
    ("rejected before reaching the order book and can be safely resubmitted").
    ``expected`` marks exchange-wide restrictions, rate limits and routine
    market outcomes (a FAK with nothing to match, the sports delay, a market
    not yet open), which are not account faults. Anything else (transport
    errors, other 5xx, 408) leaves the outcome unknown. Matched by class name:
    the SDK loads lazily.
    https://docs.polymarket.com/resources/error-codes
    """
    names = {cls.__name__ for cls in type(error).__mro__}
    if "RateLimitError" in names:
        return "rate_limited", True
    if "RequestRejectedError" not in names:
        return None
    status = getattr(error, "status", None)
    if not isinstance(status, int):
        return None
    if status == 400 and "lower than the minimum" in str(error).lower():
        return "below_min_order_size", True  # an order-size fact, not an account fault
    if status == 400 and "order crosses book" in str(error).lower():
        return "post_only_would_cross", True  # the book moved: a market fact, not an account fault
    restriction = getattr(error, "restriction", None)
    if status in (425, 429) or restriction:
        return f"restricted_{restriction or ('restarting' if status == 425 else 'rate_limited')}", True
    if status == 503:
        return "unavailable", True
    if 400 <= status < 500 and status != 408:
        slug = explain_polymarket(status, getattr(error, "code", None), str(error))["code"]
        if slug in ROUTINE_REJECTIONS:
            return SDK_REJECTION_CODES.get(slug, slug), True
        return f"http_{status}", False
    if status == 500 and "order timed out" in str(error).lower():
        return "order_timed_out", True
    return None


def _rests(status: str, order_type: Any) -> bool:
    """Whether an order with this CLOB status can still match.

    ``UNMATCHED`` is a marketable order whose sports delay ended without a
    match: a GTC/GTD order is then placed on the book, while FAK/FOK are
    killed. An unknown order type is assumed to rest, keeping its risk.
    https://docs.polymarket.com/concepts/order-lifecycle
    """
    if status == "UNMATCHED":
        return str(order_type or "").upper() not in KILLED_ORDER_TYPES
    return status in OPEN_ORDER_STATUSES


def _decimal(value: Any) -> Optional[Decimal]:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return result if result.is_finite() else None


def _epoch(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).timestamp()
    number = _decimal(value)
    if number is not None:
        number = float(number)
        return number / 1000 if number > 1e12 else number
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


def _amount(value: Decimal) -> str:
    """Exact fixed-point string; never rounds a quantity off the 0.01 grid."""
    text = format(value.normalize(), "f")
    return f"{value:.2f}" if value == value.quantize(CENT) else text


def _direction(side: str) -> tuple[str, str]:
    # The executor's canonical direction: buy YES = (yes, bid); sell YES = (no, ask).
    return ("yes", "bid") if side == "BUY" else ("no", "ask")


class PolymarketTradingClient:
    def __init__(
        self,
        gateway: Any,
        market_index: Any,
        *,
        fill_status: str = "CONFIRMED",
        settle_grace_seconds: float = 30.0,
        settlement_alert_seconds: float = 120.0,
        poll_interval_seconds: float = 1.0,
        fills_lookback_seconds: float = 86400.0,
        retention_seconds: float = 3600.0,
        clock: Callable[[], float] = time.time,
        tick_sizes: Optional[Dict[str, float]] = None,
        order_timeout_seconds: float = ORDER_TIMEOUT_SECONDS,
        cancel_timeout_seconds: float = CANCEL_TIMEOUT_SECONDS,
        heartbeats: bool = False,
    ):
        if fill_status not in DELIVERY_STATUSES:
            raise ValueError("fill_status must be CONFIRMED or MINED")
        self.gateway = gateway
        self.market_index = market_index
        from .delay import DelayBudget
        self.delay_budget = DelayBudget(lambda ticker: self.market_index.get_market_metadata(ticker)
                                       if self.market_index is not None else {})
        self.delivery_statuses = DELIVERY_STATUSES[fill_status]
        self.settle_grace_seconds = settle_grace_seconds
        self.settlement_alert_seconds = settlement_alert_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self.fills_lookback_seconds = fills_lookback_seconds
        self.retention_seconds = retention_seconds
        self.clock = clock
        for value in (order_timeout_seconds, cancel_timeout_seconds):
            if not 0 < value < float("inf"):
                raise ValueError("Polymarket order and cancel timeouts must be finite and positive")
        self.order_timeout_seconds = order_timeout_seconds
        self.cancel_timeout_seconds = cancel_timeout_seconds
        self.heartbeats = heartbeats
        self._heartbeat_id = ""
        self.heartbeat_failures = 0
        self.last_heartbeat_at: Optional[float] = None
        # Set by the executor: client_order_id -> monotonic time an entry must
        # be sent by (the signal's remaining lifetime), as for Kalshi.
        self.order_submission_deadline: Optional[Callable[[str], float]] = None
        # Tick sizes by asset ID from the market stream's tick_size_change events.
        self.tick_sizes: Dict[str, float] = tick_sizes if tick_sizes is not None else {}
        self.order_submission_validator = None
        self.latency_tracker = None
        self.orderbook_manager = None
        self._fill_callbacks: List[Callable] = []
        self._order_callbacks: List[Callable] = []
        self._error_callbacks: List[Callable] = []
        self._entries_blocked = False
        # Why Polymarket's geoblock forbids entries from this IP right now, or
        # None. Kept apart from _entries_blocked because it can lift again.
        self._geoblock_reason: Optional[str] = None
        # Exchange restrictions (engine restart, post-only, cancel-only, rate limits).
        self._entries_paused_until = 0.0
        self._orders_paused_until = 0.0
        # Post-only mode (after an engine restart): post-only orders, such as
        # maker exits, are still accepted while every other order is refused.
        self._post_only_mode_until = 0.0
        self._pause_reason = ""
        self._closing = False
        self.orders: Dict[str, Dict[str, Any]] = {}
        self.trades: Dict[str, Dict[str, Any]] = {}
        # Trade keys by order, so per-order lookups do not scan every trade.
        self._order_trades: Dict[str, Set[str]] = {}
        # Keys of settled trades dropped from memory, by match time, so a
        # later read (e.g. 24h of fills for reconciliation) does not re-add them.
        self._pruned: Dict[str, float] = {}
        self._last_prune = clock()
        # Submissions that raised after possibly reaching the CLOB, by
        # client_order_id, until the order they created is identified.
        self.uncertain: Dict[str, Dict[str, Any]] = {}
        self.stats: Counter = Counter()
        # The latest Polymarket failure per operation, explained for the dashboard.
        self.errors = ProviderErrorLog("polymarket")
        self._tasks: Set[asyncio.Task] = set()
        self._connected = False

    # ------------------------------------------------------------------ lifecycle
    async def connect(self) -> None:
        if self._connected:
            return
        await self.gateway.start()
        self._connected = True
        if await self.gateway.closed_only():
            # Polymarket allows closing positions only (e.g. a close-only region).
            self._entries_blocked = True
            self.errors.record("account", None, "close_only", "account in closed-only mode")
            logger.critical("Polymarket account is in closed-only mode; Polymarket entries are blocked")
        self._spawn(self._stream_loop(), "polymarket-user-stream")
        self._spawn(self._poll_loop(), "polymarket-settlement-poll")
        if self.heartbeats:
            self._spawn(self._heartbeat_loop(), "polymarket-order-heartbeat")

    def _spawn(self, coroutine, name: str) -> None:
        task = asyncio.create_task(coroutine, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def close(self) -> None:
        self._closing = True
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._connected:
            await self.gateway.close()
            self._connected = False

    def block_new_entries(self) -> None:
        self._entries_blocked = True

    def set_geoblock(self, reason: Optional[str]) -> None:
        """Block entries for a geoblock reason, or lift the block with None. Exits still run."""
        self._geoblock_reason = reason

    def owns_order(self, order_id: Any) -> bool:
        # Orders placed before a restart are not in memory; their ID format
        # still identifies them, so recovery reaches Polymarket, not Kalshi.
        return str(order_id) in self.orders or is_polymarket_order_id(str(order_id))

    # ------------------------------------------------------------------ callbacks
    def on_fill(self, callback: Callable) -> None:
        self._fill_callbacks.append(callback)

    def on_order_update(self, callback: Callable) -> None:
        self._order_callbacks.append(callback)

    def on_api_error(self, callback: Callable) -> None:
        self._error_callbacks.append(callback)

    def _emit(self, callbacks: List[Callable], payload: Dict[str, Any]) -> None:
        for callback in callbacks:
            try:
                callback(payload)
            except Exception:
                logger.exception("Polymarket callback failed")

    def _api_error(self, kind: str, **details: Any) -> None:
        self.stats[kind] += 1
        self._emit(self._error_callbacks, {"venue": "polymarket", "kind": kind, **details})

    # ------------------------------------------------------------------ orders
    def _blocked(self, action: str, *, attempted: bool = False, post_only: bool = False) -> Optional[Dict[str, Any]]:
        now = self.clock()
        if self._closing:
            reason = "Polymarket client is closing; order submission blocked"
        elif action == "buy" and self._entries_blocked:
            reason = "New entries are blocked; buy order submission blocked"
        elif action == "buy" and self._geoblock_reason:
            reason = f"polymarket_{self._geoblock_reason}"
        elif action == "buy" and now < self._entries_paused_until:
            reason = f"polymarket_paused_{self._pause_reason}"
        elif now < self._orders_paused_until and not (post_only and now < self._post_only_mode_until):
            reason = f"polymarket_paused_{self._pause_reason}"
        else:
            return None
        return {"error": reason, "not_submitted": not attempted}

    def _pause(self, reason: str, retry_after: Any) -> None:
        """Hold new orders while the exchange restricts them.

        Entries wait for the server's ``Retry-After``, or a default for the
        restriction when none is given. Exits wait only for an explicit
        ``Retry-After``: otherwise they keep trying, so a position is sold as
        soon as the exchange accepts orders again. Each refused try is cheap
        and is reported as not submitted.
        https://docs.polymarket.com/trading/matching-engine
        """
        default = RESTRICTION_PAUSE_SECONDS.get(reason)
        if default is None:
            return
        now = self.clock()
        server = float(retry_after) if isinstance(retry_after, (int, float)) and retry_after > 0 else None
        until = now + (server if server is not None else default)
        if until > self._entries_paused_until:
            logger.warning("Polymarket %s: new entries paused for %.0fs", reason, until - now)
            # The reason reported is the restriction holding entries the longest.
            self._entries_paused_until, self._pause_reason = until, reason
        if server is not None:
            self._orders_paused_until = max(self._orders_paused_until, now + server)
        if reason == "restricted_post_only":
            # Maker exits are post-only, so they may still go out meanwhile.
            self._post_only_mode_until = max(self._post_only_mode_until, until)
        self.stats[f"paused_{reason}"] += 1

    def _learn_min_order_size(self, ticker: str, error: BaseException) -> None:
        """Record the minimum the CLOB stated (``... lower than the minimum: 5``).

        Restored positions can lack catalog metadata; once known, the exit
        monitor holds a smaller position instead of retrying a refused sell.
        """
        match = MIN_SIZE_IN_ERROR.search(str(error))
        metadata = getattr(self.market_index, "market_metadata", {}).get(ticker)
        if match and metadata is not None:
            metadata["min_order_size"] = float(match.group(1))

    def _check_order(self, ticker: str, price: Decimal, size: Decimal, action: str) -> Optional[str]:
        metadata = (self.market_index.get_market_metadata(ticker) or {}) if self.market_index else {}
        if not 0 < price < 1:
            return "polymarket_price_out_of_range"
        if not metadata:
            # An exit must never be blocked by missing metadata (e.g. a position
            # restored after a restart); the CLOB still rejects an off-tick price.
            return "polymarket_market_not_indexed" if action == "buy" else None
        if action == 'buy':
            from .delay import seconds_delay
            if seconds_delay(metadata.get('seconds_delay')) is None:
                return 'polymarket_delay_unknown'
        # The market stream's latest tick_size_change outranks the catalog's tick.
        tick = _decimal(self.tick_sizes.get(asset_id_for(ticker)) or metadata.get("tick_size"))
        if tick and tick > 0 and price % tick != 0:
            return f"polymarket_price_off_tick_{tick}"
        minimum = _decimal(metadata.get("min_order_size"))
        if action == 'buy' and (minimum is None or minimum <= 0):
            return 'polymarket_min_order_size_unknown'
        # The CLOB rejects any order below the minimum, sells included; the exit
        # monitor holds a smaller position until the market resolves.
        if minimum and size < minimum:
            return f"polymarket_below_min_order_size_{minimum}"
        return None

    async def create_order(
        self,
        ticker: str,
        side: str,
        action: str,
        count: Any,
        order_type: str = "limit",
        yes_price: Any = None,
        no_price: Any = None,
        expiration_ts: Optional[int] = None,
        client_order_id: Optional[str] = None,
        time_in_force: Optional[str] = None,
        post_only: bool = False,
    ) -> Dict[str, Any]:
        """Submit a limit order through the shared executor's restricted contract.

        None selects the policy default. immediate_or_cancel means GTD with
        remainder cancellation for entries, and FAK for taker exits.
        Post-only exits require good_till_canceled (or None) and are cancelled
        locally at expiration_ts. Other order types or TIF values are rejected.
        """
        if order_type != "limit":
            return {"error": "polymarket_unsupported_order_type", "not_submitted": True}
        expected_tif = "good_till_canceled" if post_only else "immediate_or_cancel"
        if time_in_force not in (None, expected_tif):
            return {"error": "polymarket_unsupported_time_in_force", "not_submitted": True}
        if side != "yes":
            return {"error": "yes_only_entries" if action == "buy" else "yes_only_orders", "not_submitted": True}
        if action not in ("buy", "sell"):
            return {"error": f"unsupported_action_{action}", "not_submitted": True}
        if post_only and (action != "sell" or expiration_ts is None):
            # Only maker exits rest, and only until their expiry.
            return {"error": "polymarket_post_only_must_be_expiring_sell", "not_submitted": True}
        blocked = self._blocked(action, post_only=post_only)
        if blocked is not None:
            return blocked
        deadline = (self.order_submission_deadline(client_order_id)
                    if action == "buy" and self.order_submission_deadline is not None else None)
        price_cents = yes_price if yes_price is not None else (100 - no_price if no_price is not None else None)
        price = _decimal(price_cents)
        size = _decimal(count)
        if price is None or size is None or size <= 0 or size != size.quantize(CENT):
            return {"error": "polymarket_invalid_price_or_size", "not_submitted": True}
        price = price / 100
        problem = self._check_order(ticker, price, size, action)
        if problem:
            logger.warning("Polymarket order not sent for %s: %s", ticker, problem)
            return {"error": problem, "not_submitted": True}

        tracker = self.latency_tracker
        if tracker is not None:
            try:
                await tracker.prepare_attempt(client_order_id, 1)
            except Exception:
                logger.exception("Cannot persist submission timing intent")
                return {"error": "latency_intent_persistence_failed", "not_submitted": True}
        validator = self.order_submission_validator
        if validator is not None and action == "buy":
            reason = await validator({
                "client_order_id": client_order_id, "ticker": ticker, "side": side,
                "action": action, "count": float(size), "price": float(price * 100),
            })
            if reason:
                return {"error": reason, "not_submitted": True}
        blocked = self._blocked(action, post_only=post_only)
        if blocked is not None:
            return blocked
        timeout = self.order_timeout_seconds
        remaining = 5.0  # Standalone callers still get a bounded opportunity window.
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return {"error": "entry_expired", "not_submitted": True}
            # Never send an entry the signal no longer supports.
            timeout = min(timeout, remaining)
        if action == 'buy':
            reason, budget = self.delay_budget.check(ticker, 0, remaining, queue_complete=True)
            if reason:
                return {'error': reason, 'not_submitted': True, 'delay_budget': budget}
            if tracker is not None:
                tracker.stage(client_order_id, 'execution_delay_budget', **budget)

        poly_side = "BUY" if action == "buy" else "SELL"
        created = self.clock()
        # Entries rest-then-cancel as GTD (share-targeted); maker exits rest as
        # post-only GTD until expiration_ts; other exits kill as FAK.
        order_type, expiration = (("GTD", int(created) + ENTRY_EXPIRATION_SECONDS)
                                  if poly_side == "BUY" or post_only else ("FAK", None))
        if tracker is not None:
            tracker.stage(client_order_id, "http_attempt_started", attempt=1)
        request_started = time.monotonic()
        try:
            async with asyncio.timeout(timeout):
                response = await self.gateway.place_order(
                    asset_id=asset_id_for(ticker), side=poly_side, price=price, size=size,
                    order_type=order_type, expiration=expiration,
                    **({"post_only": True} if post_only else {}),
                )
        except Exception as error:
            self.delay_budget.record(request=time.monotonic() - request_started)
            status = getattr(error, "status", None)
            self.errors.record("order", status if isinstance(status, int) else None,
                               getattr(error, "code", None) if isinstance(getattr(error, "code", None), str) else None,
                               str(error))
            if tracker is not None:
                tracker.stage(client_order_id, "http_attempt_failed", attempt=1, error_type=type(error).__name__)
            if type(error).__name__ == "UserInputError":
                # Raised by the SDK while building the order, before anything is sent.
                return {"error": f"polymarket_invalid_order: {error}", "not_submitted": True}
            rejection = _definitive_rejection(error)
            if rejection is not None:
                # The CLOB answered and refused: no order exists, so nothing can fill.
                reason, expected = rejection
                self.stats[f"rejected_{reason}"] += 1
                logger.warning("Polymarket %s order for %s rejected (%s): %s", poly_side, ticker, reason, error)
                self._pause(reason, getattr(error, "retry_after", None))
                if reason == "below_min_order_size":
                    self._learn_min_order_size(ticker, error)
                if not expected:
                    # Persistent causes (no balance, wrong wallet, auth) must reach the kill switch.
                    self._api_error("order_rejected", ticker=ticker, reason=reason, error=str(error))
                return {"error": f"polymarket_{reason}: {error}", "not_submitted": True, "rejected": True}
            self._api_error("order_submission_failed", ticker=ticker, error=str(error))
            if client_order_id:
                # The order may exist without our knowing its ID. Polymarket has
                # no client order ID, so it is identified later by its terms.
                self.uncertain[client_order_id] = {
                    "client_order_id": client_order_id, "ticker": ticker, "asset_id": asset_id_for(ticker),
                    "side": poly_side, "price": price, "size": size, "created": created,
                }
            raise
        self.delay_budget.record(request=time.monotonic() - request_started)
        if tracker is not None:
            tracker.stage(client_order_id, "http_response_received", attempt=1)
        if not response.get("ok"):
            # Rejected at placement: no order exists, so nothing can fill.
            self.errors.record("order", None, response.get("code"), response.get("message"))
            self.stats[f"rejected_{response.get('code')}"] += 1
            if response.get("code") == "post_only_mode":
                self._pause("restricted_post_only", None)
            return {"error": f"polymarket_{response.get('code')}: {response.get('message')}",
                    "not_submitted": True, "rejected": True}

        self.errors.clear("order")
        order_id = response["order_id"]
        status = response["status"]
        immediate = response["taking_amount"] if poly_side == "BUY" else response["making_amount"]
        # A matched FAK has finished matching: its unfilled rest was killed. A
        # GTD entry has finished only when fully filled; otherwise its
        # remainder rests until cancelled.
        done = status == "matched" and (order_type == "FAK" or immediate >= size)
        self.orders[order_id] = {
            "order_id": order_id, "client_order_id": client_order_id, "ticker": ticker,
            "asset_id": asset_id_for(ticker), "side": poly_side, "price": price, "size": size,
            "order_type": order_type,
            "created": created, "status": status, "done": done, "matched": immediate if done else None,
            "trade_ids": set(response.get("trade_ids") or ()), "finished": False,
            "cancel_rest": poly_side == "BUY", "cancel_sent": False, "post_only": post_only,
        }
        logger.info("Polymarket order %s %s %s %s @ %s: %s", order_id, poly_side, size, ticker, price, status)
        if status == "delayed":
            # Held for the market's sports delay before matching; timed until it resolves.
            self.orders[order_id]["delayed"] = True
            if tracker is not None:
                metadata = self.market_index.get_market_metadata(ticker) if self.market_index else None
                delay = (metadata or {}).get("seconds_delay")
                tracker.stage(client_order_id, "order_delayed", attempt=1, seconds_delay=delay)
        self._maybe_finish(order_id)
        if status != "delayed":
            self._request_cancel_rest(order_id)
        if post_only and not done:
            self._spawn(self._expire(order_id, float(expiration_ts)), f"polymarket-expire-{order_id[:12]}")
        return {"order": self._order_payload(self.orders[order_id])}

    async def _expire(self, order_id: str, expires_at: float) -> None:
        """Cancel a resting maker exit at its expiry, as Kalshi's expiration_time would.

        If this cancel fails, the exit monitor cancels the order itself shortly
        after; the GTD expiry is the last backstop.
        """
        await asyncio.sleep(max(0.0, expires_at - self.clock()))
        order = self.orders.get(order_id)
        if order is None or order["done"] or order["cancel_sent"]:
            return
        order["cancel_sent"] = True
        await self._cancel_rest(order_id)

    def _request_cancel_rest(self, order_id: str) -> None:
        """Cancel an entry's unfilled remainder in the background."""
        order = self.orders.get(order_id)
        if order is None or not order.get("cancel_rest") or order["done"] or order["cancel_sent"]:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:  # no running loop; the poll loop retries
            return
        order["cancel_sent"] = True
        self._spawn(self._cancel_rest(order_id), f"polymarket-cancel-{order_id[:12]}")

    async def _cancel_rest(self, order_id: str) -> None:
        try:
            await self.cancel_order(order_id)
        except Exception as error:
            logger.warning("Polymarket remainder cancel for %s failed (%s); retrying; GTD expiry bounds it",
                           order_id, error)
            self._api_error("remainder_cancel_failed", order_id=order_id, error=str(error))
        order = self.orders.get(order_id)
        if order is not None and not order["done"]:
            # Not cancelled (failed, or already matching): the poll retries or settles it.
            order["cancel_sent"] = False

    def _order_payload(self, order: Dict[str, Any]) -> Dict[str, Any]:
        outcome_side, book_side = _direction(order["side"])
        payload = {
            "order_id": order["order_id"], "client_order_id": order.get("client_order_id"),
            "ticker": order["ticker"], "market_ticker": order["ticker"],
            "outcome_side": outcome_side, "book_side": book_side,
            "yes_price_dollars": f"{order['price']:.4f}", "initial_count_fp": _amount(order["size"]),
            "created_time": _iso(order["created"]), "venue": "polymarket",
            "status": order.get("terminal_status") or "pending",
        }
        if order.get("finished"):
            payload["fill_count_fp"] = _amount(order["delivered"])
            payload["ts_ms"] = int(order["finished_at"] * 1000)
        payload['pending_matched_count_fp'] = _amount(sum(
            (state['size'] for state in self._trades_of(order['order_id'])
             if not state['delivered'] and not state['failed']), Decimal(0)))
        return payload

    def pending_matched_exposure(self):
        """Matched but not yet sellable; reservations remain held until delivery.

        Do not book provisional positions or sell unconfirmed shares. This
        view makes the exposure and original match clock visible to operators.
        """
        return [dict(ticker=polymarket_ticker(s['asset_id']), action=s['side'].lower(),
                     quantity=float(s['size']), notional_dollars=float(s['size'] * s['price']),
                     matched_at=s['matched_at'], status=s['status'])
                for s in self.trades.values() if not s['delivered'] and not s['failed']]

    def _note_delay_resolved(self, order: Optional[Dict[str, Any]], status: str, observed_by: str) -> None:
        """Time the end of a sports delay: the order matched, rested or was killed.

        ``observed_by`` says how it was seen: ``user_stream`` is the moment the
        event arrived; ``poll`` can trail the real end by the poll interval.
        """
        if order is None or not order.get("delayed") or order.get("delay_resolved"):
            return
        order["delay_resolved"] = True
        tracker = self.latency_tracker
        if tracker is not None and order.get("client_order_id"):
            tracker.stage(order["client_order_id"], "delay_resolved", status=status.lower(),
                          observed_by=observed_by)

    async def cancel_order(self, order_id: str) -> Dict[str, Any]:
        order = self.orders.get(str(order_id))
        if order and order.get('delayed') and not order.get('delay_resolved'):
            return {'error': 'polymarket_pending_delay', 'canceled': [], 'not_canceled': {str(order_id): 'pending_delay'}}
        async with asyncio.timeout(self.cancel_timeout_seconds):
            result = await self.gateway.cancel_order(str(order_id))
        order = self.orders.get(str(order_id))
        if order is not None and str(order_id) in result.get("canceled", []):
            order["done"] = True
            order.setdefault("gone_at", self.clock())
            if order["matched"] is None:
                await self._read_matched(order)
            self._maybe_finish(str(order_id))
        # Terminal state (with its confirmed fill count) is reported once settled.
        payload = self._order_payload(order) if order else {"order_id": str(order_id), "status": "pending"}
        return {"order": payload}

    async def _read_matched(self, order: Dict[str, Any]) -> None:
        """Read a cancelled order's matched size, so it can finish without waiting.

        The cancel answer has no fill count; the CLOB's order record does. A
        maker exit cancelled for a stop loss must release its position at once,
        not after the settle grace. If the read fails, the poll settles the
        order on its trades instead.
        """
        try:
            matched = _decimal((await self.gateway.get_order(order["order_id"]) or {}).get("size_matched"))
            if matched is not None:
                await self._refresh_asset(order["asset_id"], since=order["created"])
                order["matched"] = matched
        except Exception as error:
            logger.warning("Polymarket order %s cancelled; its matched size is unreadable (%s)",
                           order["order_id"], error)

    async def cancel_all_resting_orders(self) -> Dict[str, Any]:
        async with asyncio.timeout(self.cancel_timeout_seconds):
            result = await self.gateway.cancel_all()
        failed = [{"order_id": order_id, "error": error} for order_id, error in result.get("not_canceled", {}).items()]
        return {"cancelled": list(result.get("canceled", [])), "failed": failed}

    async def get_order(self, order_id: str) -> Dict[str, Any]:
        order = self.orders.get(str(order_id))
        if order is not None:
            return {"order": self._order_payload(order)}
        remote = await self.gateway.get_order(str(order_id))
        status = str((remote or {}).get("status") or "").upper().removeprefix("ORDER_STATUS_")
        if remote is not None and (status not in CLOSED_ORDER_STATUSES or _rests(status, remote.get("order_type"))):
            # Open, or a status we do not recognise: either way it may still fill.
            return {"order": self._open_order_payload(remote)}
        return {"order": await self._recovered_order_payload(str(order_id), remote)}

    async def _recovered_order_payload(self, order_id: str, remote: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        """Terminal state of a finished order this process did not place (a restart).

        The count is what the order's settled trades delivered, exactly as for
        orders placed in this process. While any of its trades is unsettled, or
        the trades API has not yet caught up with the CLOB's matched size, the
        order is reported pending and the executor keeps its risk reserved.
        """
        remote = remote or {}
        asset_id = remote.get("asset_id")
        created = _epoch(remote.get("created_at"))
        since = (created - 60) if created is not None else self.clock() - self.fills_lookback_seconds
        trades = await self.gateway.trades(after=datetime.fromtimestamp(since, timezone.utc),
                                           asset_id=str(asset_id) if asset_id else None)
        fills = []
        for trade in trades:
            status = str(trade.get("status") or "").upper()
            fills.extend({**fill, "status": status} for fill in self._fills_in_trade(trade)
                         if fill["order_id"] == order_id)
        if not remote and not fills:
            # No record of the order anywhere: never assume it is done and empty.
            return {"order_id": order_id, "status": "unknown"}
        pending = {"order_id": order_id, "status": "pending", "venue": "polymarket"}
        if asset_id or fills:
            pending["ticker"] = pending["market_ticker"] = polymarket_ticker(str(asset_id or fills[0]["asset_id"]))
        settled = self.delivery_statuses | {"FAILED"}
        if any(fill["status"] not in settled for fill in fills):
            return pending
        matched = _decimal(remote.get("size_matched"))
        if matched is not None and sum((fill["size"] for fill in fills), Decimal(0)) < matched:
            return pending
        delivered = sum((fill["size"] for fill in fills if fill["status"] in self.delivery_statuses), Decimal(0))
        size = _decimal(remote.get("original_size"))
        status = "executed" if size is not None and delivered >= size else "canceled"
        finished_at = max((fill["matched_at"] for fill in fills), default=self.clock())
        return {**pending, "status": status, "fill_count_fp": _amount(delivered),
                "ts_ms": int(finished_at * 1000)}

    # ------------------------------------------------------------------ trades and settlement
    def _fills_in_trade(self, trade: Dict[str, Any]) -> List[Dict[str, Any]]:
        """This account's fills in one trade: the taker side and/or its maker orders."""
        fills = []
        trade_id = str(trade.get("id") or "")
        taker_order = str(trade.get("taker_order_id") or "")
        matched_at = _epoch(trade.get("matched_at") or trade.get("timestamp")) or self.clock()
        mine_as_taker = taker_order in self.orders or trade.get("trader_side") == "TAKER"
        if trade_id and taker_order and mine_as_taker:
            fills.append({
                "key": trade_id, "order_id": taker_order, "asset_id": str(trade.get("asset_id")),
                "side": str(trade.get("side")), "size": _decimal(trade.get("size")),
                "price": _decimal(trade.get("price")), "maker": False, "matched_at": matched_at,
            })
        wallet = (getattr(self.gateway, "wallet", "") or "").lower()
        for maker in trade.get("maker_orders") or ():
            maker_order = str(maker.get("order_id") or "")
            ours = maker_order in self.orders or (
                trade.get("trader_side") == "MAKER" and wallet
                and str(maker.get("maker_address") or "").lower() == wallet
            )
            if trade_id and maker_order and ours:
                fills.append({
                    "key": f"{trade_id}:{maker_order}", "order_id": maker_order,
                    "asset_id": str(maker.get("asset_id") or trade.get("asset_id")),
                    "side": str(maker.get("side")), "size": _decimal(maker.get("matched_amount")),
                    "price": _decimal(maker.get("price")), "maker": True, "matched_at": matched_at,
                })
        return [fill for fill in fills if fill["size"] is not None and fill["price"] is not None]

    def record_trade(self, trade: Dict[str, Any], *, deliver: bool = True, observed_by: str = "poll") -> None:
        # The TypeScript-shaped payloads spell trade statuses TRADE_STATUS_*.
        # https://docs.polymarket.com/trading/realtime-order-updates
        status = str(trade.get("status") or "").upper().removeprefix("TRADE_STATUS_")
        for fill in self._fills_in_trade(trade):
            if fill["key"] in self._pruned:
                continue  # settled and forgotten; already delivered if it ever was going to be
            state = self.trades.setdefault(fill["key"], {
                **fill, "status": None, "delivered": False, "failed": False, "first_seen": self.clock(),
                # When this process first learned of the match. Only a user-stream
                # event is a receipt time; a trade found by polling is not given one.
                "received": ({"wall_time": time.time(), "monotonic_ns": time.monotonic_ns()}
                             if observed_by == "user_stream" else None),
            })
            self._order_trades.setdefault(state["order_id"], set()).add(fill["key"])
            state["status"] = status or state["status"]
            state["updated"] = self.clock()
            state["transaction_hash"] = trade.get("transaction_hash") or state.get("transaction_hash")
            order = self.orders.get(state["order_id"])
            if order is not None:
                order["trade_ids"].add(str(trade.get("id")))
                self._note_delay_resolved(order, "matched", observed_by)
            if status == "FAILED" and not state["failed"]:
                state["failed"] = True
                if state["delivered"]:
                    logger.critical("Polymarket trade %s FAILED after its fill was booked", fill["key"])
                    self._api_error("delivered_trade_failed", trade_key=fill["key"])
                else:
                    logger.warning("Polymarket trade %s failed on-chain; no fill booked", fill["key"])
            if deliver and not state["delivered"] and not state["failed"] and state["status"] in self.delivery_statuses:
                if order is not None and order["finished"]:
                    # Its terminal count already went out without this fill.
                    logger.critical("Polymarket fill %s arrived after order %s was reported finished",
                                    fill["key"], state["order_id"])
                    self._api_error("fill_after_terminal", trade_key=fill["key"], order_id=state["order_id"])
                self._deliver(state)
            self._maybe_finish(state["order_id"])

    def _fill_payload(self, state: Dict[str, Any]) -> Dict[str, Any]:
        ticker = polymarket_ticker(state["asset_id"])
        outcome_side, book_side = _direction(state["side"])
        order = self.orders.get(state["order_id"]) or {}
        payload = {
            "trade_id": state["key"], "order_id": state["order_id"],
            "market_ticker": ticker, "ticker": ticker,
            "outcome_side": outcome_side, "book_side": book_side,
            "count_fp": _amount(state["size"]), "is_taker": not state["maker"],
            "yes_price_dollars": f"{state['price']:.4f}",
            "ts_ms": int(state["matched_at"] * 1000), "venue": "polymarket",
            "trade_status": state["status"], "transaction_hash": state.get("transaction_hash"),
        }
        if order.get("client_order_id"):
            payload["client_order_id"] = order["client_order_id"]
        outcome = getattr(self.market_index, "outcomes", {}).get(ticker) if self.market_index else None
        if state["maker"]:
            payload["fee_cost"] = "0"
        elif outcome is not None and outcome.fee is not None:
            payload["fee_cost"] = str(outcome.fee.order_fee(float(state["price"]), float(state["size"])))
        return payload

    def _trades_of(self, order_id: str) -> List[Dict[str, Any]]:
        return [self.trades[key] for key in self._order_trades.get(order_id, ()) if key in self.trades]

    def _forget_trade(self, key: str) -> None:
        state = self.trades.pop(key)
        self._pruned[key] = state["matched_at"]
        keys = self._order_trades.get(state["order_id"])
        if keys is not None:
            keys.discard(key)
            if not keys:
                del self._order_trades[state["order_id"]]

    def prune(self) -> None:
        """Drop orders finished, and trades settled, over ``retention_seconds`` ago.

        Keeps memory and per-event work bounded over a long session. Only
        settled state is dropped; anything uncertain or unsettled stays. Late
        reads of a dropped order fall back to the CLOB (``get_order``).
        """
        now = self.clock()
        cutoff = now - self.retention_seconds
        for order_id, order in list(self.orders.items()):
            if not order["finished"] or order["finished_at"] > cutoff:
                continue
            fills = self._trades_of(order_id)
            if any(state["status"] not in TERMINAL_TRADE_STATUSES for state in fills):
                continue
            for state in fills:
                self._forget_trade(state["key"])
            del self.orders[order_id]
        for key, state in list(self.trades.items()):
            # Trades of orders this process does not track (earlier runs, reconciliation reads).
            if (state["order_id"] not in self.orders and state["status"] in TERMINAL_TRADE_STATUSES
                    and state["updated"] <= cutoff and not self._uncertain_asset(state["asset_id"])):
                self._forget_trade(key)
        # Reads look back at most fills_lookback_seconds, so older keys cannot return.
        horizon = now - self.fills_lookback_seconds - self.retention_seconds
        self._pruned = {key: matched_at for key, matched_at in self._pruned.items() if matched_at >= horizon}
        self._last_prune = now

    def _deliver(self, state: Dict[str, Any]) -> None:
        state["delivered"] = True
        state["delivered_at"] = self.clock()
        self.stats["fills_delivered"] += 1
        update = {"type": "fill", "msg": self._fill_payload(state)}
        if state.get("received"):
            # Latency evidence: the fill counts from when its match arrived, not
            # from on-chain confirmation (that wait shows in fill_to_confirmation).
            update["_latency_received"] = dict(state["received"])
        self._emit(self._fill_callbacks, update)

    def _maybe_finish(self, order_id: str) -> None:
        order = self.orders.get(order_id)
        if order is None or order["finished"] or not order["done"] or order["matched"] is None:
            return
        fills = self._trades_of(order_id)
        if any(not state["delivered"] and not state["failed"] for state in fills):
            return
        if sum((state["size"] for state in fills), Decimal(0)) < order["matched"]:
            return  # some matched trades have not been seen yet
        delivered = sum((state["size"] for state in fills if state["delivered"] and not state["failed"]), Decimal(0))
        order.update(finished=True, finished_at=self.clock(), delivered=delivered,
                     terminal_status="executed" if delivered >= order["size"] else "canceled")
        self._emit(self._order_callbacks, {"type": "user_order", "msg": self._order_payload(order)})

    def handle_user_event(self, event: Dict[str, Any]) -> None:
        payload = event.get("payload") or {}
        if event.get("type") == "trade":
            self.record_trade(payload, observed_by="user_stream")
            return
        if event.get("type") != "order":
            return
        order = self.orders.get(str(payload.get("id")))
        if order is None:
            return
        matched = _decimal(payload.get("size_matched"))
        status = str(payload.get("status") or "").upper()
        if status and status != "DELAYED":
            self._note_delay_resolved(order, status, "user_stream")
        if matched is not None:
            order["matched"] = matched if order["matched"] is None else max(order["matched"], matched)
        if (payload.get("order_event_type") == "CANCELLATION" or status == "CANCELED"
                or (status == "UNMATCHED" and not _rests(status, order.get("order_type")))
                or (matched is not None and matched >= order["size"])):
            order["done"] = True
            if order["matched"] is None:
                order["matched"] = Decimal(0)
        elif status and status != "DELAYED":
            # Past any matching delay with shares unfilled: cancel the remainder.
            self._request_cancel_rest(order["order_id"])
        self._maybe_finish(order["order_id"])

    async def _stream_loop(self) -> None:
        delay = 1.0
        while not self._closing:
            try:
                async for event in self.gateway.user_events():
                    delay = 1.0
                    try:
                        self.handle_user_event(event)
                    except Exception:
                        logger.exception("Could not apply Polymarket user event")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning("Polymarket user stream error: %s", error)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)

    async def heartbeat_once(self) -> bool:
        """Send one order heartbeat; True when the CLOB accepted it."""
        for _ in range(2):  # a stale ID is retried once with the one the CLOB expects
            async with asyncio.timeout(self.cancel_timeout_seconds):
                result = await self.gateway.heartbeat(self._heartbeat_id)
            status, next_id = result.get("status"), result.get("heartbeat_id")
            if status == 200 and next_id:
                self._heartbeat_id = str(next_id)
                if self.heartbeat_failures:
                    logger.info("Polymarket order heartbeats resumed")
                self.heartbeat_failures = 0
                self.last_heartbeat_at = self.clock()
                self.errors.clear("heartbeat")
                return True
            if status == 400 and next_id and str(next_id) != self._heartbeat_id:
                self._heartbeat_id = str(next_id)
                continue
            break
        self._heartbeat_failed(status if isinstance(status, int) else None, result.get("error"))
        return False

    def _heartbeat_failed(self, status: Optional[int], error: Any) -> None:
        self.heartbeat_failures += 1
        self.errors.record("heartbeat", status, None, str(error or "heartbeat failed"))
        if self.heartbeat_failures == 2:
            # Two missed beats is past the CLOB's 10s window once armed.
            logger.critical("Polymarket order heartbeats are failing (%s); the CLOB may cancel resting orders",
                            error)
            self._api_error("heartbeat_failed", status=status, error=str(error))
        else:
            logger.warning("Polymarket order heartbeat failed (%s): %s", status, error)

    async def _heartbeat_loop(self) -> None:
        while not self._closing:
            try:
                await self.heartbeat_once()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self._heartbeat_failed(getattr(error, "status", None), f"{type(error).__name__}: {error}")
            await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)

    async def _poll_loop(self) -> None:
        while not self._closing:
            await asyncio.sleep(self.poll_interval_seconds)
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Polymarket settlement poll failed")

    def _uncertain_asset(self, asset_id: str) -> bool:
        return any(attempt["asset_id"] == asset_id for attempt in self.uncertain.values())

    async def _resolve_uncertain(self) -> None:
        """Identify the orders created by submissions that raised.

        Candidates are this account's unknown taker orders (from trades) and
        open orders on the same asset, placed no earlier than the attempt. The
        CLOB's own record of each must show the attempt's exact side, limit
        price and size, and exactly one candidate may match exactly one
        attempt; anything else stays uncertain, so its risk stays reserved.
        """
        if not self.uncertain:
            return
        now = self.clock()
        by_asset: Dict[str, List[Dict[str, Any]]] = {}
        for attempt in self.uncertain.values():
            by_asset.setdefault(attempt["asset_id"], []).append(attempt)
        open_rows = await self.gateway.open_orders()
        for asset_id, attempts in by_asset.items():
            since = min(attempt["created"] for attempt in attempts) - ADOPT_SLACK_SECONDS
            candidates = set()
            for trade in await self.gateway.trades(after=datetime.fromtimestamp(since, timezone.utc),
                                                   asset_id=asset_id):
                candidates.update(fill["order_id"] for fill in self._fills_in_trade(trade)
                                  if not fill["maker"] and fill["order_id"] not in self.orders
                                  and fill["matched_at"] >= since)
            candidates.update(str(row.get("id")) for row in open_rows
                              if str(row.get("asset_id")) == asset_id and str(row.get("id")) not in self.orders)
            matches: Dict[str, List[tuple]] = {}
            for order_id in sorted(candidates):
                remote = await self.gateway.get_order(order_id)
                if remote is None:
                    continue
                terms = (str(remote.get("side") or "").upper(), _decimal(remote.get("price")),
                         _decimal(remote.get("original_size")))
                placed = _epoch(remote.get("created_at"))
                for attempt in attempts:
                    if (terms == (attempt["side"], attempt["price"], attempt["size"])
                            and (placed is None or placed >= attempt["created"] - ADOPT_SLACK_SECONDS)):
                        matches.setdefault(attempt["client_order_id"], []).append((order_id, remote))
            claims = Counter(order_id for found in matches.values() for order_id, _ in found)
            for attempt in attempts:
                found = matches.get(attempt["client_order_id"], [])
                if len(found) == 1 and claims[found[0][0]] == 1:
                    self._adopt(attempt, *found[0])
                elif found and not attempt.get("ambiguous"):
                    attempt["ambiguous"] = True
                    logger.critical("Polymarket submission %s matches several orders %s; left unresolved",
                                    attempt["client_order_id"], [order_id for order_id, _ in found])
                    self._api_error("uncertain_order_ambiguous", client_order_id=attempt["client_order_id"])
                elif not found and now - attempt["created"] > self.settlement_alert_seconds and not attempt.get("alerted"):
                    attempt["alerted"] = True
                    logger.critical("Polymarket submission %s still unidentified after %.0fs",
                                    attempt["client_order_id"], now - attempt["created"])
                    self._api_error("uncertain_order_unresolved", client_order_id=attempt["client_order_id"])

    def _adopt(self, attempt: Dict[str, Any], order_id: str, remote: Dict[str, Any]) -> None:
        """Track an identified order as if its placement had answered normally."""
        del self.uncertain[attempt["client_order_id"]]
        status = str(remote.get("status") or "").upper().removeprefix("ORDER_STATUS_")
        order_type = str(remote.get("order_type") or "").upper() or None
        done = status in CLOSED_ORDER_STATUSES and not _rests(status, order_type)
        self.orders[order_id] = {
            "order_id": order_id, "client_order_id": attempt["client_order_id"], "ticker": attempt["ticker"],
            "asset_id": attempt["asset_id"], "side": attempt["side"], "price": attempt["price"],
            "size": attempt["size"], "order_type": order_type,
            "cancel_rest": attempt["side"] == "BUY", "cancel_sent": False,
            "created": attempt["created"], "status": status.lower(),
            "done": done, "matched": (_decimal(remote.get("size_matched")) or Decimal(0)) if done else None,
            "trade_ids": set(), "finished": False,
        }
        self.stats["uncertain_orders_adopted"] += 1
        logger.warning("Polymarket submission %s identified as order %s (%s)",
                       attempt["client_order_id"], order_id, status)
        # Links the order for the executor; fills it already received for this
        # order ID are held unmatched until this link and then applied.
        self._emit(self._order_callbacks, {"type": "user_order", "msg": self._order_payload(self.orders[order_id])})
        self._maybe_finish(order_id)

    async def poll_once(self) -> None:
        """Recover from missed stream events: settle trades, finish delayed orders."""
        await self._resolve_uncertain()
        now = self.clock()
        for order in list(self.orders.values()):
            if order["done"]:
                continue
            from .delay import seconds_delay
            delay = seconds_delay((self.market_index.get_market_metadata(order["ticker"]) or {}).get("seconds_delay"))
            # An entry's remainder must be cancelled promptly once its delay ends.
            # Unknown delay warrants a status read, never an assumption that matching ended.
            if delay is not None and now - order["created"] < delay + (0.5 if order.get("cancel_rest") else 3):
                continue
            remote = await self.gateway.get_order(order["order_id"])
            status = str((remote or {}).get("status") or "").upper()
            if status and status != "DELAYED":
                self._note_delay_resolved(order, status, "poll")
            if remote is not None and _rests(status, order.get("order_type") or remote.get("order_type")):
                if status != "DELAYED":
                    self._request_cancel_rest(order["order_id"])
                continue
            order["done"] = True
            matched = _decimal((remote or {}).get("size_matched"))
            if matched is None:
                # The CLOB no longer reports how much matched. The trades API can
                # trail it, so the count is taken from trades only after they
                # have had settle_grace_seconds to appear (below).
                order.setdefault("gone_at", now)
                continue
            await self._refresh_asset(order["asset_id"], since=order["created"])
            order["matched"] = max(order["matched"] or Decimal(0), matched)
            self._maybe_finish(order["order_id"])
        pending_assets = {}
        for state in self.trades.values():
            if state["status"] in TERMINAL_TRADE_STATUSES:
                continue
            if now - state["first_seen"] > self.settlement_alert_seconds and not state.get("alerted"):
                state["alerted"] = True
                logger.critical("Polymarket trade %s still %s after %.0fs", state["key"], state["status"],
                                now - state["first_seen"])
                self._api_error("settlement_delayed", trade_key=state["key"])
            if now - state.get("updated", state["first_seen"]) >= 2:
                pending_assets[state["asset_id"]] = min(state["matched_at"], pending_assets.get(state["asset_id"], now))
        for order in self.orders.values():
            if order["done"] and not order["finished"]:
                pending_assets.setdefault(order["asset_id"], order["created"])
        for asset_id, since in pending_assets.items():
            await self._refresh_asset(asset_id, since=since)
        for order in list(self.orders.values()):
            if not order["done"] or order["finished"]:
                continue
            if order["matched"] is None:
                # Matched size unknown: settle on trades once they had time to appear.
                gone_at = order.get("gone_at")
                ready = gone_at is not None and now - gone_at >= self.settle_grace_seconds
            else:
                # Missing trades are not evidence that known matches failed.
                # Keep the reservation until every matched share is accounted
                # for by a delivered or explicitly failed trade.
                seen = sum((state["size"] for state in self._trades_of(order["order_id"])), Decimal(0))
                if (seen < order["matched"]
                        and now - order["created"] > self.settlement_alert_seconds
                        and not order.get("missing_trades_alerted")):
                    order["missing_trades_alerted"] = True
                    logger.critical("Polymarket order %s has %s of %s matched shares accounted for",
                                    order["order_id"], seen, order["matched"])
                    self._api_error("settlement_delayed", order_id=order["order_id"],
                                    matched=str(order["matched"]), accounted=str(seen))
                self._maybe_finish(order["order_id"])
                continue
            if ready:
                fills = self._trades_of(order["order_id"])
                if all(state["status"] in TERMINAL_TRADE_STATUSES for state in fills):
                    seen = sum((state["size"] for state in fills), Decimal(0))
                    logger.warning("Polymarket order %s: trades show %s of %s matched; finishing",
                                   order["order_id"], seen, order["matched"])
                    order["matched"] = seen
                    self._maybe_finish(order["order_id"])
        if now - self._last_prune >= PRUNE_INTERVAL_SECONDS:
            self.prune()

    async def _refresh_asset(self, asset_id: str, *, since: float) -> None:
        after = datetime.fromtimestamp(since - 60, timezone.utc)
        for trade in await self.gateway.trades(after=after, asset_id=asset_id):
            self.record_trade(trade)

    # ------------------------------------------------------------------ reconciliation reads
    def _open_order_payload(self, order: Dict[str, Any]) -> Dict[str, Any]:
        side = str(order.get("side") or "").upper()
        outcome_side, book_side = _direction(side)
        size = _decimal(order.get("original_size")) or Decimal(0)
        matched = _decimal(order.get("size_matched")) or Decimal(0)
        known = self.orders.get(str(order.get("id")))
        ticker = polymarket_ticker(str(order.get("asset_id")))
        return {
            "order_id": str(order.get("id")), "client_order_id": (known or {}).get("client_order_id"),
            "ticker": ticker, "status": "resting", "outcome_side": outcome_side, "book_side": book_side,
            "yes_price_dollars": f"{_decimal(order.get('price')) or 0:.4f}",
            "remaining_count_fp": _amount(max(size - matched, Decimal(0))), "fill_count_fp": _amount(matched),
            "created_time": _iso(_epoch(order.get("created_at")) or self.clock()), "venue": "polymarket",
        }

    async def get_orders(
        self, status: str = "open", *, ticker: Optional[str] = None, limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Return open and locally pending orders, optionally filtered by ticker.

        Historical status queries are unsupported. A limit is applied after
        merging pending risk and filtering; omit it for full reconciliation.
        """
        if status != "open":
            raise ValueError("Polymarket get_orders supports only status='open'")
        if limit is not None and (type(limit) is not int or limit <= 0):
            raise ValueError("Polymarket get_orders limit must be a positive integer")
        rows = [self._open_order_payload(order) for order in await self.gateway.open_orders()]
        listed = {row["order_id"] for row in rows}
        for order in self.orders.values():
            # A delayed order is live risk even if the CLOB does not list it as open.
            if not order["done"] and order["order_id"] not in listed:
                rows.append({**self._order_payload(order), "status": "pending",
                             "remaining_count_fp": _amount(order["size"]), "fill_count_fp": "0.00"})
        if ticker is not None:
            rows = [row for row in rows if row["ticker"] == ticker]
        return {"orders": rows if limit is None else rows[:limit]}

    @staticmethod
    def _resolved(row: Dict[str, Any]) -> bool:
        """A position in a resolved market: no longer traded, its payout is fixed."""
        return resolved_position_row(row)

    async def get_positions(self, ticker: Optional[str] = None) -> Dict[str, Any]:
        positions = []
        for row in await self.gateway.positions():
            if self._resolved(row):
                # Settled in the ledger at its payout (see SettlementMonitor), so
                # it is not an open position, even before it is redeemed.
                continue
            size = _decimal(row.get("current_size")) or Decimal(0)
            if size <= 0:
                continue
            if size < CENT:
                logger.warning("Ignoring Polymarket dust position %s of %s shares", row.get("asset_id"), size)
                continue
            asset_ticker = polymarket_ticker(str(row.get("asset_id")))
            if ticker is not None and asset_ticker != ticker:
                continue
            cost = _decimal(row.get("entry_cost_usdc")) or Decimal(0)
            average = _decimal(row.get("avg_price")) or Decimal(0)
            exposure = cost if cost > 0 else average * size
            positions.append({
                "ticker": asset_ticker, "position_fp": _amount(size),
                "market_exposure_dollars": str(exposure),
                "last_updated_ts": _epoch(row.get("last_event_at")) or 0,
                "venue": "polymarket", "current_value_dollars": str(row.get("current_value") or 0),
            })
        return {"positions": positions}

    async def get_fills(self, limit: int = 100, order_id: Optional[str] = None, **_: Any) -> Dict[str, Any]:
        after = datetime.fromtimestamp(self.clock() - self.fills_lookback_seconds, timezone.utc)
        fills = []
        for trade in await self.gateway.trades(after=after):
            self.record_trade(trade, deliver=False)
            status = str(trade.get("status") or "").upper()
            if status not in self.delivery_statuses:
                continue
            for fill in self._fills_in_trade(trade):
                if fill["order_id"] not in self.orders and self._uncertain_asset(fill["asset_id"]):
                    # Possibly an uncertain submission's order: reported once it
                    # is identified and carries its client_order_id.
                    continue
                if order_id is None or fill["order_id"] == str(order_id):
                    fills.append(self._fill_payload({**fill, "status": status,
                                                     "transaction_hash": trade.get("transaction_hash")}))
        fills.sort(key=lambda fill: fill["ts_ms"], reverse=True)
        return {"fills": fills[:limit]}

    async def get_balance(self) -> Dict[str, Any]:
        cash = await self.gateway.collateral_balance()
        positions = [row for row in await self.gateway.positions() if not self._resolved(row)]
        value = sum((_decimal(row.get("current_value")) or Decimal(0) for row in positions), Decimal(0))
        return {"balance": float(cash * 100), "portfolio_value": float(value * 100)}

    async def get_user_data_timestamp(self) -> Dict[str, Any]:
        now = self.clock()
        as_of = now
        for state in self.trades.values():
            if not state["failed"] and state["status"] not in TERMINAL_TRADE_STATUSES:
                as_of = min(as_of, state["matched_at"] - 0.001)
            delivered_at = state.get("delivered_at")
            if delivered_at is not None and now - delivered_at < self.settle_grace_seconds:
                as_of = min(as_of, delivered_at - 0.001)
        for order in self.orders.values():
            if not order["finished"]:
                as_of = min(as_of, order["created"] - 0.001)
        for attempt in self.uncertain.values():
            as_of = min(as_of, attempt["created"] - 0.001)
        return {"as_of_time": _iso(as_of)}

    def get_rate_limit_stats(self) -> Dict[str, Any]:
        stats: Dict[str, Any] = dict(self.stats)
        rate_limit = getattr(self.gateway, "rate_limit", None)
        if isinstance(rate_limit, dict):
            # Polymarket's per-signer limiter, from the latest order or cancel response.
            stats["rate_limit"] = dict(rate_limit)
            stats["rate_limit_warnings"] = getattr(self.gateway, "rate_limit_warnings", 0)
        return stats

