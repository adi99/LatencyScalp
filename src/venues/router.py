"""One exchange client for the executor across Kalshi and Polymarket.

The executor calls a single client. This router sends ``PM-`` tickers and
Polymarket order IDs to the Polymarket client, and merges the account reads
that reconciliation compares against the ledger (positions, open orders, recent
fills, balance, and the user-data watermark, which takes the older of the two
venues so a lagging venue keeps the snapshot non-authoritative). Everything
else, including Kalshi-only features such as order groups and queue positions,
goes to the Kalshi client unchanged.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from .tickers import is_polymarket_ticker


def _as_of(response: Any) -> Optional[float]:
    """The response's watermark, or None when it has no readable one."""
    raw = response.get("as_of_time") if isinstance(response, dict) else None
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


class VenueRoutingClient:
    def __init__(self, kalshi: Any, polymarket: Any, *, orderbook_manager: Any = None):
        object.__setattr__(self, "kalshi", kalshi)
        object.__setattr__(self, "polymarket", polymarket)
        object.__setattr__(self, "orderbook_manager", orderbook_manager or getattr(kalshi, "orderbook_manager", None))

    def __getattr__(self, name: str) -> Any:
        return getattr(self.kalshi, name)

    def __setattr__(self, name: str, value: Any) -> None:
        # Hooks the executor installs (submission validator, latency tracker,
        # entry deadline) must apply to both venues.
        if name in ("order_submission_validator", "latency_tracker", "order_submission_deadline"):
            setattr(self.polymarket, name, value)
        setattr(self.kalshi, name, value)

    # ------------------------------------------------------------------ callbacks
    def on_fill(self, callback) -> None:
        self.kalshi.on_fill(callback)
        self.polymarket.on_fill(callback)

    def on_order_update(self, callback) -> None:
        self.kalshi.on_order_update(callback)
        self.polymarket.on_order_update(callback)

    def on_api_error(self, callback) -> None:
        self.kalshi.on_api_error(callback)
        self.polymarket.on_api_error(callback)

    def block_new_entries(self) -> None:
        self.kalshi.block_new_entries()
        self.polymarket.block_new_entries()

    # ------------------------------------------------------------------ orders
    def _for_ticker(self, ticker: Any):
        return self.polymarket if is_polymarket_ticker(ticker) else self.kalshi

    def _for_order(self, order_id: Any):
        return self.polymarket if self.polymarket.owns_order(order_id) else self.kalshi

    async def create_order(self, ticker: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return await self._for_ticker(ticker).create_order(ticker, *args, **kwargs)

    async def queue_order(self, order_params: Dict[str, Any]):
        if not is_polymarket_ticker(order_params.get("ticker")):
            return await self.kalshi.queue_order(order_params)
        # Polymarket has no batch queue; submit immediately.
        params = dict(order_params)
        return await self.polymarket.create_order(params.pop("ticker"), **params)

    async def cancel_order(self, order_id: str) -> Dict[str, Any]:
        return await self._for_order(order_id).cancel_order(order_id)

    async def get_order(self, order_id: str) -> Dict[str, Any]:
        return await self._for_order(order_id).get_order(order_id)

    async def cancel_all_resting_orders(self) -> Dict[str, Any]:
        kalshi, polymarket = await asyncio.gather(
            self.kalshi.cancel_all_resting_orders(), self.polymarket.cancel_all_resting_orders(),
            return_exceptions=True,
        )
        merged: Dict[str, Any] = {"cancelled": [], "failed": []}
        for venue, result in (("kalshi", kalshi), ("polymarket", polymarket)):
            if isinstance(result, BaseException):
                merged["failed"].append({"venue": venue, "error": str(result)})
                continue
            merged["cancelled"].extend(result.get("cancelled", []))
            merged["failed"].extend(result.get("failed", []))
        return merged

    async def get_queue_positions(self, *, market_tickers=None, **kwargs: Any) -> Dict[str, Any]:
        kalshi_tickers = [ticker for ticker in market_tickers or [] if not is_polymarket_ticker(ticker)]
        if market_tickers is not None and not kalshi_tickers:
            return {"queue_positions": []}
        return await self.kalshi.get_queue_positions(market_tickers=kalshi_tickers or market_tickers, **kwargs)

    # ------------------------------------------------------------------ merged reads
    async def get_positions(self, ticker: Any = None) -> Dict[str, Any]:
        if ticker is not None:
            return await self._for_ticker(ticker).get_positions(ticker)
        kalshi, polymarket = await asyncio.gather(self.kalshi.get_positions(), self.polymarket.get_positions())
        return {**kalshi, "positions": list(kalshi.get("positions", [])) + list(polymarket.get("positions", []))}

    async def get_orders(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        kalshi, polymarket = await asyncio.gather(
            self.kalshi.get_orders(*args, **kwargs), self.polymarket.get_orders(*args, **kwargs),
        )
        return {**kalshi, "orders": list(kalshi.get("orders", [])) + list(polymarket.get("orders", []))}

    async def get_fills(self, *args: Any, order_id: Any = None, **kwargs: Any) -> Dict[str, Any]:
        if order_id is not None:
            return await self._for_order(order_id).get_fills(*args, order_id=order_id, **kwargs)
        kalshi, polymarket = await asyncio.gather(
            self.kalshi.get_fills(*args, **kwargs), self.polymarket.get_fills(*args, **kwargs),
        )
        return {**kalshi, "fills": list(kalshi.get("fills", [])) + list(polymarket.get("fills", []))}

    async def get_balance(self) -> Dict[str, Any]:
        kalshi, polymarket = await asyncio.gather(self.kalshi.get_balance(), self.polymarket.get_balance())
        merged = dict(kalshi)
        for key in ("balance", "portfolio_value"):
            merged[key] = float(kalshi.get(key, 0) or 0) + float(polymarket.get(key, 0) or 0)
        merged["venues"] = {"kalshi": kalshi, "polymarket": polymarket}
        return merged

    async def get_user_data_timestamp(self) -> Dict[str, Any]:
        kalshi, polymarket = await asyncio.gather(
            self.kalshi.get_user_data_timestamp(), self.polymarket.get_user_data_timestamp(),
        )
        kalshi_as_of, polymarket_as_of = _as_of(kalshi), _as_of(polymarket)
        # An unreadable watermark is passed on, not dropped: the executor then
        # rejects it as it would any malformed response, rather than trusting
        # the other venue's watermark for both.
        if kalshi_as_of is None:
            return kalshi
        if polymarket_as_of is None:
            return polymarket
        return kalshi if kalshi_as_of <= polymarket_as_of else polymarket
