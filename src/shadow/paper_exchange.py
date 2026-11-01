"""Shadow mode's paper exchange: live order handling with simulated matching.

In shadow mode the executor's exchange client is a ``PaperTradingClient``.
Everything from the executor onward is the live code: order links, fill and
order updates, positions, the ledger, exits, settlement and accounting. Only
the exchange is simulated:

- An order arrives after half the venue's configured round trip, plus a
  Polymarket market's sports delay, and is matched against the live order book
  as it stands then. A move during the latency, by competitors or pulled
  depth, therefore costs the fill, as it would live.
- Taker orders walk the levels within their limit and fill at each level's
  price; the rest is cancelled. Depth this exchange already took at a level
  stays deducted across size changes until the level disappears.
- A post-only sell rests behind the displayed size at its price. Public trades
  buying at or above its price use up that queue first, then fill only
  the remaining observed volume. Quote changes alone never prove a fill.
- Fees come from the bot's own fee calculator, at the maker or taker rate.

The real clients are used for market data only; this client never calls an
order method on them. See docs/STRATEGY.md ("Shadow paper trading") for the
model's limits.
"""
from __future__ import annotations

import asyncio
import itertools
import math
import random
import time
from types import SimpleNamespace
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from ..utils.logger import get_logger
from ..venues.tickers import is_polymarket_ticker

logger = get_logger(__name__)

TERMINAL = ("executed", "canceled")
# Attributes the executor may read from its client that are pure market data.
MARKET_DATA = frozenset({"orderbook_manager", "resolve_exchange_index", "get_rate_limit_stats",
                         "market_cache", "get_market"})


def _amount(value: float) -> str:
    return f"{value:.2f}"


def _whole_cents(value: float) -> float:
    """Contract counts to two decimals, never rounding a fill up."""
    return math.floor(value * 100 + 1e-9) / 100


class PaperOrder:
    __slots__ = ("order_id", "client_order_id", "ticker", "action", "price", "size", "filled",
                 "post_only", "status", "queue_ahead", "expires_at", "fills", "created_at", "polymarket", "round_trip_seconds",
                 "matched", "matches", "pending_settlements", "final_status")

    def __init__(self, order_id, client_order_id, ticker, action, price, size, post_only, expires_at):
        self.order_id, self.client_order_id, self.ticker = order_id, client_order_id, ticker
        self.action, self.price, self.size, self.post_only = action, float(price), float(size), post_only
        self.filled, self.status, self.queue_ahead = 0.0, "pending", 0.0
        self.matched, self.matches, self.pending_settlements, self.final_status = 0.0, [], 0, None
        self.expires_at, self.fills, self.created_at = expires_at, [], time.time()
        self.round_trip_seconds = 0.0
        self.polymarket = is_polymarket_ticker(ticker)

    @property
    def remaining(self) -> float:
        return _whole_cents(self.size - self.matched)


class PaperExchange:
    """Matching against live books. Results go to the registered callbacks."""

    def __init__(self, books, *, fee_calculator, latency_seconds: Callable[[str], float],
                 sports_delay: Callable[[str], Optional[float]] = lambda ticker: None,
                 sleep=asyncio.sleep, clock=time.time, latency_jitter=0.0, rng=None,
                 max_book_age_seconds=None, confirmation_seconds=2.0,
                 confirmation_failure_probability=.01):
        if (not math.isfinite(confirmation_seconds) or confirmation_seconds < 0
                or not math.isfinite(confirmation_failure_probability)
                or not 0 <= confirmation_failure_probability <= 1):
            raise ValueError('Invalid Polymarket paper confirmation assumptions')
        self.books, self.fees = books, fee_calculator
        self.latency_seconds, self.sports_delay = latency_seconds, sports_delay
        self.sleep, self.clock = sleep, clock
        self.latency_jitter = latency_jitter
        self.rng = rng or random.Random()
        self.max_book_age_seconds = max_book_age_seconds
        self.confirmation_seconds = confirmation_seconds
        self.confirmation_failure_probability = confirmation_failure_probability
        self.orders: Dict[str, PaperOrder] = {}
        self.fill_callbacks: List[Callable] = []
        self.order_callbacks: List[Callable] = []
        # (ticker, 'ask'|'bid', price) -> (displayed size when last taken, size taken)
        self._taken: Dict[Tuple[str, str, float], Tuple[float, float]] = {}
        self._seen_trades: Dict[str, None] = {}
        self._ids = itertools.count(1)
        self._tasks: set = set()
        # Fill counts of orders placed before a restart, from the shadow ledger.
        self.restored_fill_counts: Dict[str, float] = {}

    # ------------------------------------------------------------- order book
    def _levels(self, ticker: str, kind: str) -> List[Tuple[float, float]]:
        """YES asks ascending or YES bids descending, as (price cents, size)."""
        snapshot = self.books.get_orderbook_snapshot(ticker)
        if not snapshot:
            return []
        rows = [(float(r["price"]), float(r["size"])) for r in snapshot.get("yes", [])
                if r.get("type") == kind and float(r.get("size") or 0) > 0]
        return sorted(rows, reverse=(kind == "bid"))

    def _available(self, ticker: str, kind: str, price: float, displayed: float) -> float:
        taken = self._taken.get((ticker, kind, price))
        if taken is None:
            return displayed
        return max(0.0, displayed - taken[1])

    def _take(self, ticker: str, kind: str, price: float, displayed: float, size: float) -> None:
        before = self._taken.get((ticker, kind, price))
        used = before[1] if before else 0.0
        self._taken[(ticker, kind, price)] = (displayed, used + size)

    def _ready(self, ticker: str) -> bool:
        try:
            if not self.books.is_ready(ticker):
                return False
            if self.max_book_age_seconds is not None:
                age = self.books.get_age_seconds(ticker)
                return isinstance(age, (int, float)) and math.isfinite(age) and 0 <= age <= self.max_book_age_seconds
            return True
        except Exception:
            return False

    def sample_latency(self, ticker: str) -> float:
        """Mean-preserving lognormal RTT; variation is a model, not measured evidence."""
        mean = self.latency_seconds(ticker)
        sigma = self.latency_jitter
        return mean * self.rng.lognormvariate(-sigma * sigma / 2, sigma) if sigma else mean

    # ----------------------------------------------------------------- orders
    def new_order(self, client_order_id, ticker, action, price, size, *, post_only=False, expires_at=None):
        order = PaperOrder(f"paper-{next(self._ids)}-{client_order_id}", client_order_id, ticker,
                           action, price, size, post_only, expires_at)
        order.round_trip_seconds = self.sample_latency(ticker)
        self.orders[order.order_id] = order
        return order

    async def arrive(self, order: PaperOrder) -> Optional[str]:
        """Wait for the order to reach the exchange; a refusal reason, or None."""
        await self.sleep(order.round_trip_seconds / 2)
        if order.post_only:
            if not self._ready(order.ticker):
                return "book_unavailable_or_stale"
            bids = self._levels(order.ticker, "bid")
            if bids and bids[0][0] >= order.price:
                return "post_only_would_cross"
            order.queue_ahead = sum(size for price, size in self._levels(order.ticker, "ask")
                                    if price == order.price)
            order.status = "resting"
            if order.expires_at is not None:
                self._spawn(self._expire(order))
            return None
        delay = self.sports_delay(order.ticker) if order.polymarket else None
        if delay:
            order.status = "delayed"
            self._spawn(self._match_after(order, delay))
        else:
            self.match_taker(order)
        return None

    async def _match_after(self, order: PaperOrder, delay: float) -> None:
        await self.sleep(delay)
        if order.status == "delayed":
            self.match_taker(order)

    def match_taker(self, order: PaperOrder) -> None:
        """Fill within the limit from the live book; cancel the rest."""
        if self._ready(order.ticker):
            buy = order.action == "buy"
            for price, displayed in self._levels(order.ticker, "ask" if buy else "bid"):
                if (price > order.price) if buy else (price < order.price):
                    break
                size = _whole_cents(min(order.remaining, self._available(
                    order.ticker, "ask" if buy else "bid", price, displayed)))
                if size > 0:
                    self._take(order.ticker, "ask" if buy else "bid", price, displayed, size)
                    self._fill(order, price, size, maker=False)
                if order.remaining <= 0:
                    break
        self._finish(order, "executed" if order.remaining <= 0 else "canceled")

    def on_book_update(self, ticker: str) -> None:
        """Do not infer executions or queue advancement from quote changes alone."""
        # A disappearing ask may be cancelled behind us; a bid touching the
        # limit does not prove that our resting order was executed.
        for key in list(self._taken):
            market, kind, price = key
            if market == ticker and not any(p == price for p, _ in self._levels(ticker, kind)):
                self._taken.pop(key, None)

    def on_trade(self, ticker: str, taker_bought_yes: bool, yes_price: float, quantity: float,
                 trade_id: Optional[str] = None) -> None:
        """A public trade: buyers at a resting sell's price reach it after its queue."""
        if not taker_bought_yes or quantity <= 0:
            return
        if trade_id:
            if trade_id in self._seen_trades:
                return
            self._seen_trades[trade_id] = None
            while len(self._seen_trades) > 10000:
                self._seen_trades.pop(next(iter(self._seen_trades)))
        if not self._ready(ticker):
            return
        remaining_volume = quantity
        orders = sorted((o for o in self.orders.values()
                         if o.ticker == ticker and o.status == "resting"), key=lambda o: o.price)
        for order in orders:
            if yes_price + 1e-9 < order.price or remaining_volume <= 0:
                continue
            # Conservatively require observed volume to clear the queue even
            # when the print is above our limit. Never invent swept volume.
            ahead = min(order.queue_ahead, remaining_volume)
            order.queue_ahead -= ahead
            remaining_volume -= ahead
            size = _whole_cents(min(order.remaining, remaining_volume))
            if size > 0:
                self._fill(order, order.price, size, maker=True)
                remaining_volume -= size
            if order.remaining <= 0:
                self._finish(order, "executed")

    def cancel(self, order_id: str) -> Dict[str, Any]:
        order = self.orders.get(order_id)
        if order is None:
            # Placed before a restart: in-memory state is gone, so no more fills.
            filled = self.restored_fill_counts.get(order_id, 0.0)
            return {"order_id": order_id, "status": "canceled", "fill_count_fp": _amount(filled),
                    "remaining_count_fp": "0.00"}
        if order.status not in TERMINAL:
            self._finish(order, "canceled")
        return self.payload(order)

    async def _expire(self, order: PaperOrder) -> None:
        await self.sleep(max(0.0, order.expires_at - self.clock()))
        if order.status == "resting":
            self._finish(order, "canceled")

    # --------------------------------------------------------------- results
    def _fill(self, order: PaperOrder, price: float, size: float, *, maker: bool) -> None:
        order.matched = _whole_cents(order.matched + size)
        fee = self.fees.order_fee(size, price, maker, ticker=order.ticker)
        outcome_side, book_side = ("yes", "bid") if order.action == "buy" else ("no", "ask")
        msg = {
            "trade_id": f"{order.order_id}-fill-{len(order.matches) + 1}", "order_id": order.order_id,
            "client_order_id": order.client_order_id, "market_ticker": order.ticker, "ticker": order.ticker,
            "outcome_side": outcome_side, "book_side": book_side, "count_fp": _amount(size),
            "is_taker": not maker, "fee_cost": f"{fee:.4f}", "yes_price_dollars": f"{price / 100:.4f}",
            "ts_ms": int(self.clock() * 1000), "paper": True,
            "paper_round_trip_ms": order.round_trip_seconds * 1000,
        }
        order.matches.append(msg)
        if order.polymarket and (self.confirmation_seconds > 0 or self.confirmation_failure_probability > 0):
            msg.update(venue='polymarket', trade_status='MATCHED')
            order.pending_settlements += 1
            self._spawn(self._settle_fill(order, msg, size))
            return
        if order.polymarket:
            msg.update(venue='polymarket', trade_status='CONFIRMED')
        order.filled = _whole_cents(order.filled + size)
        order.fills.append(msg)
        self._emit(self.fill_callbacks, {"type": "fill", "msg": msg}, order.round_trip_seconds / 2)

    async def _settle_fill(self, order, msg, size):
        await self.sleep(self.confirmation_seconds)
        failed = self.rng.random() < self.confirmation_failure_probability
        msg['trade_status'] = 'FAILED' if failed else 'CONFIRMED'
        if not failed:
            order.filled = _whole_cents(order.filled + size)
            order.fills.append(msg)
            self._emit(self.fill_callbacks, {'type': 'fill', 'msg': msg}, order.round_trip_seconds / 2)
        order.pending_settlements -= 1
        if order.final_status is not None and not order.pending_settlements:
            self._finish(order, 'executed' if order.filled >= order.size else 'canceled')

    def _finish(self, order: PaperOrder, status: str) -> None:
        if order.pending_settlements:
            order.final_status = status
            order.status = 'pending_settlement'
            self._emit(self.order_callbacks, {'type': 'user_order', 'msg': self.payload(order)}, order.round_trip_seconds / 2)
            return
        order.status = status
        self._emit(self.order_callbacks, {"type": "user_order", "msg": self.payload(order)}, order.round_trip_seconds / 2)

    def payload(self, order: PaperOrder) -> Dict[str, Any]:
        outcome_side, book_side = ("yes", "bid") if order.action == "buy" else ("no", "ask")
        return {
            "order_id": order.order_id, "client_order_id": order.client_order_id,
            "ticker": order.ticker, "market_ticker": order.ticker, "status": order.status,
            "outcome_side": outcome_side, "book_side": book_side,
            "yes_price_dollars": f"{order.price / 100:.4f}", "initial_count_fp": _amount(order.size),
            "fill_count_fp": _amount(order.filled), "remaining_count_fp": _amount(order.size - order.filled),
            'pending_matched_count_fp': _amount(sum(float(m['count_fp']) for m in order.matches
                                                    if m.get('trade_status') == 'MATCHED')),
            "ts_ms": int(self.clock() * 1000), "paper": True,
            "paper_round_trip_ms": order.round_trip_seconds * 1000,
            **({"venue": "polymarket"} if order.polymarket else {}),
        }

    async def _deliver(self, callbacks, update, delay):
        await self.sleep(delay)
        self._emit(callbacks, update)

    def _emit(self, callbacks: Iterable[Callable], update: Dict[str, Any], delay=0.0) -> None:
        if delay > 0:
            self._spawn(self._deliver(list(callbacks), update, delay))
            return
        for callback in list(callbacks):
            try:
                result = callback(update)
                if asyncio.iscoroutine(result):
                    self._spawn(result)
            except Exception:
                logger.exception("Paper exchange callback failed")

    def _spawn(self, coroutine) -> None:
        task = asyncio.get_running_loop().create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def close(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def pending_matched_exposure(self):
        return [dict(ticker=o.ticker, action=o.action, quantity=float(m['count_fp']),
                     notional_dollars=float(m['count_fp']) * float(m['yes_price_dollars']),
                     matched_at=m['ts_ms'] / 1000, status='MATCHED')
                for o in self.orders.values() for m in o.matches
                if m.get('trade_status') == 'MATCHED']


class PaperTradingClient:
    """The executor's client in shadow mode: paper orders, real market data.

    Order methods are handled here. Only the read-only market-data names in
    ``MARKET_DATA`` pass through to the real client; anything else raises
    AttributeError, so no order method of a real client is reachable.
    """

    def __init__(self, real_client, exchange: PaperExchange, *, polymarket_trading=None):
        self._real = real_client
        self.exchange = exchange
        self._polymarket_trading = polymarket_trading
        # Hooks the executor installs, as on the real clients.
        self.order_submission_validator = None
        self.order_submission_deadline = None
        self.latency_tracker = None
        # Kalshi-only controls that do not exist on a paper exchange.
        self.order_group_id = None
        self.order_queue: List[Dict[str, Any]] = []
        self.order_queue_lock = asyncio.Lock()
        self._entries_blocked = False
        self._closing = False
        # The executor reads the Polymarket delay budget through ``polymarket``.
        budget = getattr(polymarket_trading, "delay_budget", None)
        self.polymarket = SimpleNamespace(delay_budget=budget, market_index=getattr(polymarket_trading, 'market_index', None)) if budget is not None else None

    def __getattr__(self, name: str) -> Any:
        if name in MARKET_DATA:
            return getattr(self._real, name)
        raise AttributeError(f"{name} is not available on the paper exchange")

    # ------------------------------------------------------------- callbacks
    def on_fill(self, callback) -> None:
        self.exchange.fill_callbacks.append(callback)

    def on_order_update(self, callback) -> None:
        self.exchange.order_callbacks.append(callback)

    def on_api_error(self, callback) -> None:
        pass  # A paper exchange has no API to fail.

    # ------------------------------------------------------------------ state
    def block_new_entries(self) -> None:
        self._entries_blocked = True

    def owns_order(self, order_id: Any) -> bool:
        return str(order_id).startswith("paper-")

    def restore_order_route(self, metadata: Dict[str, Any]) -> None:
        pass

    async def discard_queued_entries(self) -> List[str]:
        return []

    async def queue_order(self, order_params: Dict[str, Any]) -> Dict[str, Any]:
        return {"error": "Batch submission is not simulated", "not_submitted": True}

    async def flush_order_queue(self) -> List[Dict[str, Any]]:
        return []

    async def get_queue_positions(self, **kwargs) -> Dict[str, Any]:
        return {"queue_positions": []}

    async def get_order(self, order_id: str) -> Dict[str, Any]:
        order = self.exchange.orders.get(str(order_id))
        if order is None:
            return {"order": self.exchange.cancel(str(order_id))}
        return {"order": self.exchange.payload(order)}

    async def get_orders(self, **kwargs) -> Dict[str, Any]:
        return {"orders": [self.exchange.payload(o) for o in self.exchange.orders.values()
                           if o.status not in TERMINAL]}

    async def get_fills(self, order_id: Optional[str] = None, **kwargs) -> Dict[str, Any]:
        orders = ([self.exchange.orders[order_id]] if order_id in self.exchange.orders
                  else [] if order_id else self.exchange.orders.values())
        return {"fills": [fill for order in orders for fill in order.fills]}

    def pending_matched_exposure(self):
        return self.exchange.pending_matched_exposure()

    async def get_positions(self, **kwargs) -> Dict[str, Any]:
        return {"market_positions": []}  # Positions live in the shadow ledger.

    async def get_user_data_timestamp(self) -> Dict[str, Any]:
        return {}

    # ---------------------------------------------------------------- orders
    def _refused(self, action: str) -> Optional[Dict[str, Any]]:
        if self._closing:
            return {"error": "Paper exchange is closing; order submission blocked", "not_submitted": True}
        if action == "buy" and self._entries_blocked:
            return {"error": "New entries are blocked; buy order submission blocked", "not_submitted": True}
        return None

    async def create_order(self, ticker: str, side: str, action: str, count, order_type: str = "limit",
                           yes_price=None, no_price=None, expiration_ts=None, client_order_id=None,
                           time_in_force=None, post_only: bool = False, exchange_index=None) -> Dict[str, Any]:
        """Run the live client's last checks, then hand the order to the paper exchange."""
        if side != "yes":
            return {"error": "yes_only_entries" if action == "buy" else "yes_only_orders", "not_submitted": True}
        if action not in ("buy", "sell"):
            return {"error": f"unsupported_action_{action}", "not_submitted": True}
        if post_only and (action != "sell" or expiration_ts is None):
            return {"error": "post_only_must_be_expiring_sell", "not_submitted": True}
        refused = self._refused(action)
        if refused:
            return refused
        price = yes_price if yes_price is not None else (100 - no_price if no_price is not None else None)
        if order_type == "market":
            price = 99 if action == "buy" else 1
        try:
            price, size = float(price), float(count)
        except (TypeError, ValueError):
            return {"error": "invalid_price_or_size", "not_submitted": True}
        if not 0 < price < 100 or size <= 0:
            return {"error": "invalid_price_or_size", "not_submitted": True}
        polymarket = is_polymarket_ticker(ticker)
        trading = self._polymarket_trading
        if polymarket and trading is not None and hasattr(trading, "_check_order"):
            from decimal import Decimal
            problem = trading._check_order(ticker, Decimal(str(price)) / 100, Decimal(str(size)), action)
            if problem:
                return {"error": problem, "not_submitted": True}
        deadline = (self.order_submission_deadline(client_order_id)
                    if action == "buy" and self.order_submission_deadline is not None else None)
        tracker = self.latency_tracker
        if tracker is not None:
            try:
                await tracker.prepare_attempt(client_order_id, 1)
            except Exception:
                logger.exception("Cannot persist submission timing intent")
                return {"error": "latency_intent_persistence_failed", "not_submitted": True}
        validator = self.order_submission_validator
        if validator is not None and action == "buy":
            reason = await validator({"client_order_id": client_order_id, "ticker": ticker, "side": side,
                                      "action": action, "count": size, "price": price})
            if reason:
                return {"error": reason, "not_submitted": True}
        refused = self._refused(action)
        if refused:
            return refused
        remaining = 5.0
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return {"error": "entry_expired", "not_submitted": True}
        if polymarket and action == "buy" and self.polymarket is not None:
            reason, budget = self.polymarket.delay_budget.check(ticker, 0, remaining, queue_complete=True)
            if reason:
                return {"error": reason, "not_submitted": True, "delay_budget": budget}
            if tracker is not None:
                tracker.stage(client_order_id, "execution_delay_budget", **budget)

        order = self.exchange.new_order(client_order_id, ticker, action, price, size, post_only=post_only,
                                        expires_at=float(expiration_ts) if post_only else None)
        if tracker is not None:
            tracker.stage(client_order_id, "http_attempt_started", attempt=1)
        refusal = await self.exchange.arrive(order)
        await self.exchange.sleep(order.round_trip_seconds / 2)
        if tracker is not None:
            tracker.stage(client_order_id, "http_response_received", attempt=1)
        if refusal:
            self.exchange.orders.pop(order.order_id, None)
            return {"error": refusal, "not_submitted": True, "rejected": True}
        if order.status == "delayed" and tracker is not None:
            tracker.stage(client_order_id, "order_delayed", attempt=1,
                          seconds_delay=self.exchange.sports_delay(ticker))
        return {"order": self.exchange.payload(order)}

    async def cancel_order(self, order_id: str) -> Dict[str, Any]:
        order = self.exchange.orders.get(str(order_id))
        latency = self.exchange.sample_latency(order.ticker if order else "")
        await self.exchange.sleep(latency / 2)
        result = self.exchange.cancel(str(order_id))
        await self.exchange.sleep(latency / 2)
        return {"order": result}

    async def cancel_all_resting_orders(self) -> Dict[str, Any]:
        open_ids = [o.order_id for o in self.exchange.orders.values() if o.status not in TERMINAL]
        for order_id in open_ids:
            await self.cancel_order(order_id)
        return {"canceled": open_ids, "failed": []}

    async def get_balance(self) -> Dict[str, Any]:
        return {}  # The paper bankroll is applied directly; see PaperBankroll.

    async def close(self) -> None:
        self._closing = True
        await self.exchange.close()


class PaperBankroll:
    """Paper equity: a starting balance plus the shadow ledger's realized P&L.

    Applied through the position manager's own setters, so sizing and cash
    limits follow results as they follow the account in live trading.
    """

    def __init__(self, ledger, position_manager, *, starting_balance: float, venues: Iterable[str]):
        self.ledger, self.position_manager = ledger, position_manager
        self.starting_balance = float(starting_balance)
        self.venues = list(venues) or ["kalshi"]

    async def refresh(self) -> Dict[str, Any]:
        realized = float(await self.ledger.realized_pnl_total())
        equity = max(0.0, self.starting_balance + realized)
        positions = await self.position_manager.get_all_positions(include_cost_basis=True)
        open_cost = {venue: 0.0 for venue in self.venues}
        for position in positions:
            venue = "polymarket" if is_polymarket_ticker(position.get("ticker")) else "kalshi"
            cost = position.get("total_cost_cents")
            if cost is None:
                cost = float(position.get("entry_price") or 0) * float(position.get("size") or 0)
            open_cost[venue] = open_cost.get(venue, 0.0) + float(cost) / 100
        share = equity / len(self.venues)
        cash = {venue: max(0.0, share - open_cost.get(venue, 0.0)) for venue in self.venues}
        self.position_manager.set_bankroll(equity)
        setter = getattr(self.position_manager, "set_venue_cash", None)
        if setter is not None:
            setter(cash)
        return {"equity": equity, "venue_cash": cash, "realized": realized}

    async def run(self, interval: float = 2.0) -> None:
        while True:
            try:
                await self.refresh()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Could not refresh the paper bankroll")
            await asyncio.sleep(interval)
