"""Polymarket trading behind the ``KalshiAsyncClient`` surface the executor uses.

The executor, ledger and reconciliation already handle orders, fills and
positions exactly once and fail closed. This client lets them trade Polymarket
unchanged by speaking their payload shapes (Kalshi's documented user-fill and
order formats) for ``PM-`` tickers.

How Polymarket differs, and how it is handled:

- **Orders.** Entries and exits are share-sized limit orders posted as FAK
  (fill what is available at the limit or better, kill the rest), signed with
  the official SDK. Post-only maker orders are not supported: the exit monitor
  sells at the bid instead. A definitive rejection (``fak_not_filled``, no
  balance, ...) creates no order and is reported as ``not_submitted``.
- **Sports delay.** Marketable sports orders can come back ``delayed`` and match
  after the market's ``secondsDelay``. The order stays pending until order or
  trade events (or polling) show it finished.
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
import time
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, List, Optional, Set

from src.utils.logger import get_logger
from src.venues.tickers import asset_id_for, polymarket_ticker

logger = get_logger(__name__)

TERMINAL_TRADE_STATUSES = frozenset({"CONFIRMED", "FAILED"})
DELIVERY_STATUSES = {"CONFIRMED": frozenset({"CONFIRMED"}), "MINED": frozenset({"MINED", "CONFIRMED"})}
CENT = Decimal("0.01")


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
        clock: Callable[[], float] = time.time,
    ):
        if fill_status not in DELIVERY_STATUSES:
            raise ValueError("fill_status must be CONFIRMED or MINED")
        self.gateway = gateway
        self.market_index = market_index
        self.delivery_statuses = DELIVERY_STATUSES[fill_status]
        self.settle_grace_seconds = settle_grace_seconds
        self.settlement_alert_seconds = settlement_alert_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self.fills_lookback_seconds = fills_lookback_seconds
        self.clock = clock
        self.order_submission_validator = None
        self.latency_tracker = None
        self.orderbook_manager = None
        self._fill_callbacks: List[Callable] = []
        self._order_callbacks: List[Callable] = []
        self._error_callbacks: List[Callable] = []
        self._entries_blocked = False
        self._closing = False
        self.orders: Dict[str, Dict[str, Any]] = {}
        self.trades: Dict[str, Dict[str, Any]] = {}
        self.stats: Counter = Counter()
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
            logger.critical("Polymarket account is in closed-only mode; Polymarket entries are blocked")
        self._spawn(self._stream_loop(), "polymarket-user-stream")
        self._spawn(self._poll_loop(), "polymarket-settlement-poll")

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

    def owns_order(self, order_id: Any) -> bool:
        return str(order_id) in self.orders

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
    def _blocked(self, action: str, *, attempted: bool = False) -> Optional[Dict[str, Any]]:
        if self._closing:
            reason = "Polymarket client is closing; order submission blocked"
        elif action == "buy" and self._entries_blocked:
            reason = "New entries are blocked; buy order submission blocked"
        else:
            return None
        return {"error": reason, "not_submitted": not attempted}

    def _check_order(self, ticker: str, price: Decimal, size: Decimal, action: str) -> Optional[str]:
        metadata = (self.market_index.get_market_metadata(ticker) or {}) if self.market_index else {}
        if not metadata:
            return "polymarket_market_not_indexed"
        if not 0 < price < 1:
            return "polymarket_price_out_of_range"
        tick = _decimal(metadata.get("tick_size"))
        if tick and tick > 0 and price % tick != 0:
            return f"polymarket_price_off_tick_{tick}"
        minimum = _decimal(metadata.get("min_order_size"))
        # Exits may need to sell a remainder below the minimum; only entries are held to it.
        if action == "buy" and minimum and size < minimum:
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
        if side != "yes":
            return {"error": "yes_only_entries" if action == "buy" else "yes_only_orders", "not_submitted": True}
        if action not in ("buy", "sell"):
            return {"error": f"unsupported_action_{action}", "not_submitted": True}
        if post_only:
            return {"error": "polymarket_maker_orders_unsupported", "not_submitted": True}
        blocked = self._blocked(action)
        if blocked is not None:
            return blocked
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
        blocked = self._blocked(action)
        if blocked is not None:
            return blocked

        poly_side = "BUY" if action == "buy" else "SELL"
        created = self.clock()
        if tracker is not None:
            tracker.stage(client_order_id, "http_attempt_started", attempt=1)
        try:
            response = await self.gateway.place_order(
                asset_id=asset_id_for(ticker), side=poly_side, price=price, size=size, order_type="FAK",
            )
        except Exception as error:
            if tracker is not None:
                tracker.stage(client_order_id, "http_attempt_failed", attempt=1, error_type=type(error).__name__)
            if type(error).__name__ == "UserInputError":
                # Raised by the SDK while building the order, before anything is sent.
                return {"error": f"polymarket_invalid_order: {error}", "not_submitted": True}
            self._api_error("order_submission_failed", ticker=ticker, error=str(error))
            raise
        if tracker is not None:
            tracker.stage(client_order_id, "http_response_received", attempt=1)
        if not response.get("ok"):
            # Rejected at placement: no order exists, so nothing can fill.
            self.stats[f"rejected_{response.get('code')}"] += 1
            return {"error": f"polymarket_{response.get('code')}: {response.get('message')}",
                    "not_submitted": True, "rejected": True}

        order_id = response["order_id"]
        status = response["status"]
        immediate = response["taking_amount"] if poly_side == "BUY" else response["making_amount"]
        self.orders[order_id] = {
            "order_id": order_id, "client_order_id": client_order_id, "ticker": ticker,
            "asset_id": asset_id_for(ticker), "side": poly_side, "price": price, "size": size,
            "created": created, "status": status,
            # A matched FAK has finished matching: its unfilled rest was killed.
            "done": status == "matched", "matched": immediate if status == "matched" else None,
            "trade_ids": set(response.get("trade_ids") or ()), "finished": False,
        }
        logger.info("Polymarket order %s %s %s %s @ %s: %s", order_id, poly_side, size, ticker, price, status)
        self._maybe_finish(order_id)
        return {"order": self._order_payload(self.orders[order_id])}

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
        return payload

    async def cancel_order(self, order_id: str) -> Dict[str, Any]:
        result = await self.gateway.cancel_order(str(order_id))
        order = self.orders.get(str(order_id))
        if order is not None and str(order_id) in result.get("canceled", []):
            order["done"] = True
            self._maybe_finish(str(order_id))
        # Terminal state (with its confirmed fill count) is reported once settled.
        payload = self._order_payload(order) if order else {"order_id": str(order_id), "status": "pending"}
        return {"order": payload}

    async def cancel_all_resting_orders(self) -> Dict[str, Any]:
        result = await self.gateway.cancel_all()
        failed = [{"order_id": order_id, "error": error} for order_id, error in result.get("not_canceled", {}).items()]
        return {"cancelled": list(result.get("canceled", [])), "failed": failed}

    async def get_order(self, order_id: str) -> Dict[str, Any]:
        order = self.orders.get(str(order_id))
        if order is None:
            remote = await self.gateway.get_order(str(order_id))
            if remote is None:
                return {"order": {"order_id": str(order_id), "status": "unknown"}}
            return {"order": self._open_order_payload(remote)}
        return {"order": self._order_payload(order)}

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

    def record_trade(self, trade: Dict[str, Any], *, deliver: bool = True) -> None:
        status = str(trade.get("status") or "").upper()
        for fill in self._fills_in_trade(trade):
            state = self.trades.setdefault(fill["key"], {**fill, "status": None, "delivered": False,
                                                         "failed": False, "first_seen": self.clock()})
            state["status"] = status or state["status"]
            state["updated"] = self.clock()
            state["transaction_hash"] = trade.get("transaction_hash") or state.get("transaction_hash")
            order = self.orders.get(state["order_id"])
            if order is not None:
                order["trade_ids"].add(str(trade.get("id")))
            if status == "FAILED" and not state["failed"]:
                state["failed"] = True
                if state["delivered"]:
                    logger.critical("Polymarket trade %s FAILED after its fill was booked", fill["key"])
                    self._api_error("delivered_trade_failed", trade_key=fill["key"])
                else:
                    logger.warning("Polymarket trade %s failed on-chain; no fill booked", fill["key"])
            if deliver and not state["delivered"] and not state["failed"] and state["status"] in self.delivery_statuses:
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

    def _deliver(self, state: Dict[str, Any]) -> None:
        state["delivered"] = True
        state["delivered_at"] = self.clock()
        self.stats["fills_delivered"] += 1
        self._emit(self._fill_callbacks, {"type": "fill", "msg": self._fill_payload(state)})

    def _maybe_finish(self, order_id: str) -> None:
        order = self.orders.get(order_id)
        if order is None or order["finished"] or not order["done"] or order["matched"] is None:
            return
        fills = [state for state in self.trades.values() if state["order_id"] == order_id]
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
            self.record_trade(payload)
            return
        if event.get("type") != "order":
            return
        order = self.orders.get(str(payload.get("id")))
        if order is None:
            return
        matched = _decimal(payload.get("size_matched"))
        status = str(payload.get("status") or "").upper()
        if matched is not None:
            order["matched"] = matched if order["matched"] is None else max(order["matched"], matched)
        if (payload.get("order_event_type") == "CANCELLATION" or status in ("CANCELED", "UNMATCHED")
                or (matched is not None and matched >= order["size"])):
            order["done"] = True
            if order["matched"] is None:
                order["matched"] = Decimal(0)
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

    async def _poll_loop(self) -> None:
        while not self._closing:
            await asyncio.sleep(self.poll_interval_seconds)
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Polymarket settlement poll failed")

    async def poll_once(self) -> None:
        """Recover from missed stream events: settle trades, finish delayed orders."""
        now = self.clock()
        for order in list(self.orders.values()):
            if order["done"]:
                continue
            delay = (self.market_index.get_market_metadata(order["ticker"]) or {}).get("seconds_delay") or 0
            if now - order["created"] < float(delay) + 3:
                continue
            remote = await self.gateway.get_order(order["order_id"])
            status = str((remote or {}).get("status") or "").upper()
            if remote is None or status not in ("LIVE", "DELAYED"):
                await self._refresh_asset(order["asset_id"], since=order["created"])
                matched = _decimal((remote or {}).get("size_matched"))
                if matched is None:
                    matched = sum((state["size"] for state in self.trades.values()
                                   if state["order_id"] == order["order_id"]), Decimal(0))
                order["matched"] = matched
                order["done"] = True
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
            # The placement response's matched amount is trusted until trades
            # account for it; past the alert window, settle on what trades show.
            if (order["done"] and not order["finished"]
                    and now - order["created"] > self.settlement_alert_seconds):
                fills = [state for state in self.trades.values() if state["order_id"] == order["order_id"]]
                if all(state["status"] in TERMINAL_TRADE_STATUSES for state in fills):
                    seen = sum((state["size"] for state in fills), Decimal(0))
                    logger.warning("Polymarket order %s: trades show %s of %s matched; finishing",
                                   order["order_id"], seen, order["matched"])
                    order["matched"] = seen
                    self._maybe_finish(order["order_id"])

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

    async def get_orders(self, status: str = "open", **_: Any) -> Dict[str, Any]:
        rows = [self._open_order_payload(order) for order in await self.gateway.open_orders()]
        listed = {row["order_id"] for row in rows}
        for order in self.orders.values():
            # A delayed order is live risk even if the CLOB does not list it as open.
            if not order["done"] and order["order_id"] not in listed:
                rows.append({**self._order_payload(order), "status": "pending",
                             "remaining_count_fp": _amount(order["size"]), "fill_count_fp": "0.00"})
        return {"orders": rows}

    async def get_positions(self, ticker: Optional[str] = None) -> Dict[str, Any]:
        positions = []
        for row in await self.gateway.positions():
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
                if order_id is None or fill["order_id"] == str(order_id):
                    fills.append(self._fill_payload({**fill, "status": status,
                                                     "transaction_hash": trade.get("transaction_hash")}))
        fills.sort(key=lambda fill: fill["ts_ms"], reverse=True)
        return {"fills": fills[:limit]}

    async def get_balance(self) -> Dict[str, Any]:
        cash = await self.gateway.collateral_balance()
        positions = await self.gateway.positions()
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
        return {"as_of_time": _iso(as_of)}

    def get_rate_limit_stats(self) -> Dict[str, Any]:
        return dict(self.stats)

