"""Fail-closed strategy-level admission limits around exchange-native controls."""

from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Deque, Dict, Iterable, Optional, Tuple


@dataclass(frozen=True)
class HardRiskLimits:
    max_open_order_notional: Decimal
    max_open_order_count: int
    max_contracts_per_minute: int
    max_turnover: Decimal
    turnover_window_seconds: float = 86400.0


class HardRiskController:
    """Tracks rolling fill limits and evaluates new entry orders.

    Exchange order groups provide the hard 15-second matched-contract circuit
    breaker. These longer-window limits are an additional local admission gate;
    exits are deliberately never rejected by this controller.
    """

    def __init__(self, limits: HardRiskLimits):
        self.limits = limits
        self._fills: Deque[Tuple[float, str, int, Decimal]] = deque()
        self._seen_fill_ids: set[str] = set()

    def restore(self, rows: Iterable[Dict[str, Any]]) -> None:
        for row in rows:
            self.record_fill(
                str(row["fill_id"]), float(row["size"]),
                Decimal(str(row["price_cents"])), float(row["timestamp"]),
            )

    def _prune(self, now: Optional[float] = None) -> None:
        now = time.time() if now is None else now
        horizon = max(60.0, self.limits.turnover_window_seconds)
        while self._fills and now - self._fills[0][0] > horizon:
            _timestamp, fill_id, _size, _price = self._fills.popleft()
            self._seen_fill_ids.discard(fill_id)

    def record_fill(
        self, fill_id: str, size: int, price_cents: Decimal, timestamp: Optional[float] = None
    ) -> None:
        if fill_id in self._seen_fill_ids:
            return
        self._prune(timestamp)
        self._seen_fill_ids.add(fill_id)
        self._fills.append((timestamp or time.time(), fill_id, size, price_cents))

    @staticmethod
    def _pending_values(pending_orders: Iterable[Dict[str, Any]]) -> Tuple[int, Decimal]:
        count = 0
        notional = Decimal("0")
        for order in pending_orders:
            if order.get("action") != "buy":
                continue
            count += 1
            notional += Decimal(str(order.get("size", 0))) * Decimal(
                str(order.get("price", 0))
            ) / Decimal("100")
        return count, notional

    def contract_headroom(self, pending_orders: Iterable[Dict[str, Any]]) -> int:
        """Contracts one more entry may buy now under max_contracts_per_minute.

        Entry sizing is capped by this, so a large balance sizes an order down
        to the limit rather than having the limit refuse the whole order.
        """
        now = time.time()
        self._prune(now)
        pending = sum(order.get('size', 0) for order in pending_orders if order.get('action') == 'buy')
        filled = sum(size for ts, _fid, size, _price in self._fills if now - ts <= 60)
        return max(0, int(self.limits.max_contracts_per_minute - filled - pending))

    def reject_reason(
        self, *, size: int, price_cents: int, pending_orders: Iterable[Dict[str, Any]]
    ) -> Optional[str]:
        now = time.time()
        self._prune(now)
        pending_orders = list(pending_orders)
        open_count, open_notional = self._pending_values(pending_orders)
        pending_contracts = sum(
            order.get('size', 0) for order in pending_orders if order.get('action') == 'buy'
        )
        proposed_notional = Decimal(str(size)) * Decimal(str(price_cents)) / Decimal("100")
        minute_contracts = round(sum(size for ts, _fid, size, _price in self._fills if now - ts <= 60), 2)
        turnover = sum(
            Decimal(str(size)) * price / Decimal("100")
            for ts, _fid, size, price in self._fills
            if now - ts <= self.limits.turnover_window_seconds
        )
        if open_count + 1 > self.limits.max_open_order_count:
            return "max_open_order_count"
        if open_notional + proposed_notional > self.limits.max_open_order_notional:
            return "max_open_order_notional"
        if round(minute_contracts + pending_contracts + size, 2) > self.limits.max_contracts_per_minute:
            return "max_contracts_per_minute"
        if turnover + open_notional + proposed_notional > self.limits.max_turnover:
            return "max_turnover"
        return None

    def snapshot(self, pending_orders: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
        now = time.time()
        self._prune(now)
        pending_orders = list(pending_orders)
        count, notional = self._pending_values(pending_orders)
        minute_contracts = round(sum(size for ts, _fid, size, _price in self._fills if now - ts <= 60), 2)
        turnover = sum(
            Decimal(str(size)) * price / Decimal("100")
            for ts, _fid, size, price in self._fills
            if now - ts <= self.limits.turnover_window_seconds
        )
        return {
            "open_order_count": count,
            "open_order_notional": float(notional),
            "contracts_last_minute": minute_contracts,
            "pending_buy_contracts": sum(
                row.get('size', 0) for row in pending_orders if row.get('action') == 'buy'
            ),
            "turnover": float(turnover),
            "limits": {
                "open_order_count": self.limits.max_open_order_count,
                "open_order_notional": float(self.limits.max_open_order_notional),
                "contracts_per_minute": self.limits.max_contracts_per_minute,
                "turnover": float(self.limits.max_turnover),
                "turnover_window_seconds": self.limits.turnover_window_seconds,
            },
        }
