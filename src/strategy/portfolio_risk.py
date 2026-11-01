"""Portfolio-wide admission controls and multidimensional exposure reporting.

The engine accepts plain mappings so live positions, pending reservations, and
replay data share one deterministic risk calculation. ``PositionManager`` calls
it while holding its reservation lock, keeping portfolio sizing atomic.
"""

from __future__ import annotations

import math
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Deque, Dict, Iterable, Mapping, Optional, Tuple


@dataclass(frozen=True)
class PortfolioRiskLimits:
    """Hard portfolio caps, expressed in dollars unless noted otherwise."""

    max_event_exposure: float
    max_sport_exposure: float
    max_league_exposure: float
    max_start_bucket_exposure: float
    max_correlated_exposure: float
    max_liquidity_adjusted_loss: float
    max_settlement_exposure: float
    max_unresolved_exposure: float
    max_turnover: float
    max_fee_budget: float
    turnover_window_seconds: float = 86400.0
    volatility_target: float = 0.20
    minimum_size_multiplier: float = 0.10
    max_drawdown: float = 500.0
    drawdown_floor_multiplier: float = 0.25
    consecutive_loss_limit: int = 3
    cooldown_seconds: float = 300.0
    default_strategy_budget: float = 500.0


@dataclass(frozen=True)
class PortfolioDecision:
    approved_size: int
    reason: Optional[str]


class PortfolioRiskEngine:
    """Enforce cross-market capital limits and produce explainable snapshots."""

    def __init__(
        self,
        limits: PortfolioRiskLimits,
        *,
        strategy_budgets: Optional[Mapping[str, float]] = None,
    ) -> None:
        self.limits = limits
        self.strategy_budgets = {
            str(key): float(value) for key, value in (strategy_budgets or {}).items()
        }
        self._turnover: Deque[Tuple[float, float]] = deque()
        self._fees: Deque[Tuple[float, float]] = deque()
        self._equity = 0.0
        self._equity_peak = 0.0
        self._consecutive_losses = 0
        self._cooldown_until = 0.0

    @staticmethod
    def _context(item: Mapping[str, Any]) -> Dict[str, Any]:
        return dict(item.get("risk_context") or item.get("execution_context") or {})

    @classmethod
    def event_id(cls, item: Mapping[str, Any]) -> str:
        context = cls._context(item)
        explicit = context.get("event_id") or item.get("event_id")
        if explicit:
            return str(explicit)
        ticker = str(item.get("ticker") or "unknown")
        parts = ticker.split("-")
        return "-".join(parts[:-1]) if len(parts) >= 3 else ticker

    @staticmethod
    def start_bucket(value: Any, now: Optional[float] = None) -> str:
        """Group starts into operational horizons used by concentration limits."""
        if value in {None, ""}:
            return "unknown"
        now = time.time() if now is None else now
        try:
            starts = (
                float(value)
                if isinstance(value, (int, float))
                else datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
            )
        except (TypeError, ValueError):
            return "unknown"
        seconds = starts - now
        if seconds <= 0:
            return "started"
        if seconds <= 3600:
            return "0-1h"
        if seconds <= 21600:
            return "1-6h"
        if seconds <= 86400:
            return "6-24h"
        return "24h+"

    @classmethod
    def dimensions(cls, item: Mapping[str, Any], now: float) -> Dict[str, str]:
        context = cls._context(item)
        sport = str(context.get("sport") or item.get("sport") or "unknown")
        event = cls.event_id(item)
        return {
            "event": event,
            "sport": sport,
            "league": str(context.get("league") or item.get("league") or sport),
            "start_time": cls.start_bucket(context.get("start_time"), now),
            "strategy": str(context.get("strategy_id") or "latency_scalp"),
            "correlation": str(context.get("correlation_group") or event),
        }

    @staticmethod
    def _notional(item: Mapping[str, Any]) -> float:
        if item.get("exposure") is not None:
            return max(0.0, float(item["exposure"]))
        size = max(0, float(item.get("size") or item.get("quantity") or 0))
        price = float(item.get("price") or item.get("entry_price") or 0)
        return size * price / 100.0

    @classmethod
    def _liquidity_multiplier(cls, item: Mapping[str, Any]) -> float:
        """Increase loss estimates for shallow books and wider spreads."""
        context = cls._context(item)
        notional = max(cls._notional(item), 0.01)
        depth = max(0.0, float(context.get("book_depth_dollars") or 0.0))
        spread = max(0.0, float(context.get("spread_cents") or 0.0))
        depth_penalty = 2.0 if depth <= 0 else max(1.0, notional / depth)
        return min(5.0, depth_penalty + spread / 100.0)

    @staticmethod
    def _fee_per_contract(context: Mapping[str, Any]) -> float:
        """Estimated entry fee per contract from the proposal's context."""
        return max(0.0, float(context.get("estimated_fee_per_contract") or 0.0))

    @classmethod
    def _pending_fees(cls, pending_orders: Iterable[Mapping[str, Any]]) -> float:
        """Entry fees reserved by the unfilled portions of pending buys."""
        return sum(
            max(0.0, float(order.get("size") or 0)) * cls._fee_per_contract(cls._context(order))
            for order in pending_orders if order.get("action") == "buy"
        )

    def _prune(self, now: float) -> None:
        cutoff = now - self.limits.turnover_window_seconds
        while self._turnover and self._turnover[0][0] < cutoff:
            self._turnover.popleft()
        while self._fees and self._fees[0][0] < cutoff:
            self._fees.popleft()

    def record_fill(self, notional: float, fee: float = 0.0, *, now: Optional[float] = None) -> None:
        """Record turnover/fees and debit incurred fees from risk equity.

        Fees affect drawdown immediately, but are not separate losing trades.
        Exit accounting supplies the net result for the loss streak.
        """
        timestamp = time.time() if now is None else now
        self._prune(timestamp)
        self._turnover.append((timestamp, max(0.0, float(notional))))
        if fee:
            paid = max(0.0, float(fee))
            self._fees.append((timestamp, paid))
            self._equity -= paid

    def record_realized_pnl(
        self, pnl: float, *, equity_pnl: Optional[float] = None, now: Optional[float] = None,
    ) -> None:
        """Record a net exit result for the loss streak.

        When fees were already debited by record_fill, equity_pnl supplies
        the gross realization so those fees are not subtracted twice.
        """
        timestamp = time.time() if now is None else now
        self._equity += float(pnl if equity_pnl is None else equity_pnl)
        self._equity_peak = max(self._equity_peak, self._equity)
        if pnl < 0:
            self._consecutive_losses += 1
            if self._consecutive_losses >= self.limits.consecutive_loss_limit:
                self._cooldown_until = max(
                    self._cooldown_until, timestamp + self.limits.cooldown_seconds
                )
        elif pnl > 0:
            self._consecutive_losses = 0

    def _capital_multiplier(self, context: Mapping[str, Any]) -> float:
        volatility = max(0.0, float(context.get("volatility") or 0.0))
        volatility_multiplier = (
            1.0 if not volatility or volatility <= self.limits.volatility_target
            else self.limits.volatility_target / volatility
        )
        drawdown = max(0.0, self._equity_peak - self._equity)
        drawdown_multiplier = max(
            self.limits.drawdown_floor_multiplier,
            1.0 - drawdown / self.limits.max_drawdown,
        )
        return max(
            self.limits.minimum_size_multiplier,
            min(1.0, volatility_multiplier, drawdown_multiplier),
        )

    @staticmethod
    def _records(
        positions: Iterable[Mapping[str, Any]],
        pending_orders: Iterable[Mapping[str, Any]],
    ) -> list[Mapping[str, Any]]:
        return list(positions) + [
            order for order in pending_orders if order.get("action") == "buy"
        ]

    def _aggregate(
        self, records: Iterable[Mapping[str, Any]], now: float
    ) -> Dict[str, Any]:
        """Aggregate gross, directional net, and liquidity-adjusted exposure.

        Binary or explicitly exhaustive outcome groups receive a guaranteed-payout
        credit only when every outcome is represented. This avoids unsafe netting
        between merely correlated markets.
        """
        by_dimension = {
            name: defaultdict(
                lambda: {"gross": 0.0, "net": 0.0, "liquidity_adjusted_loss": 0.0}
            )
            for name in ("event", "sport", "league", "start_time", "strategy", "correlation")
        }
        settlement = unresolved = gross = liquidity_loss = 0.0
        outcome_groups: Dict[str, Dict[str, Any]] = defaultdict(
            lambda: {"sizes": defaultdict(int), "outcome_count": 0}
        )
        for item in records:
            notional = self._notional(item)
            context = self._context(item)
            dimensions = self.dimensions(item, now)
            signed = notional if str(item.get("side", "yes")).lower() == "yes" else -notional
            adjusted = notional * self._liquidity_multiplier(item)
            gross += notional
            liquidity_loss += adjusted
            for name, value in dimensions.items():
                bucket = by_dimension[name][value]
                bucket["gross"] += notional
                bucket["net"] += signed
                bucket["liquidity_adjusted_loss"] += adjusted
            minimum = context.get('min_order_size')
            dust = (str(item.get('ticker', '')).startswith('PM-') and item.get('action') != 'buy'
                    and isinstance(minimum, (int, float)) and not isinstance(minimum, bool)
                    and math.isfinite(minimum) and 0 < float(item.get('size') or 0) < minimum)
            settlement += notional if context.get("settlement_pending") or dust else 0.0
            unresolved += notional if context.get("unresolved") else 0.0
            group_name = str(context.get("outcome_group") or f"binary:{item.get('ticker')}")
            group = outcome_groups[group_name]
            outcome = str(context.get("outcome") or item.get("side") or "yes")
            group["sizes"][outcome] += float(item.get("size") or item.get("quantity") or 0)
            group["outcome_count"] = max(
                group["outcome_count"], int(context.get("outcome_count") or 2)
            )
        guaranteed_payout = sum(
            min(group["sizes"].values())
            for group in outcome_groups.values()
            if len(group["sizes"]) >= group["outcome_count"]
        )
        return {
            "gross": gross,
            "netted_loss": max(0.0, gross - guaranteed_payout),
            "guaranteed_payout": guaranteed_payout,
            "liquidity_adjusted_loss": liquidity_loss,
            "settlement_exposure": settlement,
            "unresolved_exposure": unresolved,
            "by": {name: dict(values) for name, values in by_dimension.items()},
        }

    def assess_entry(
        self,
        *,
        positions: Iterable[Mapping[str, Any]],
        pending_orders: Iterable[Mapping[str, Any]],
        proposal: Mapping[str, Any],
        now: Optional[float] = None,
    ) -> PortfolioDecision:
        """Approve, reduce, or reject one entry against every portfolio cap."""
        timestamp = time.time() if now is None else now
        self._prune(timestamp)
        requested = max(0, int(proposal.get("size") or 0))
        price = max(0.0, float(proposal.get("price") or 0.0))
        if requested <= 0 or price <= 0:
            return PortfolioDecision(0, "invalid_order")
        if timestamp < self._cooldown_until:
            return PortfolioDecision(0, "consecutive_loss_cooldown")

        context = self._context(proposal)
        pending_orders = list(pending_orders)
        multiplier = self._capital_multiplier(context)
        approved = max(1, math.floor(requested * multiplier))
        aggregate = self._aggregate(self._records(positions, pending_orders), timestamp)
        dimensions = self.dimensions(proposal, timestamp)
        caps = {
            "event": self.limits.max_event_exposure,
            "sport": self.limits.max_sport_exposure,
            "league": self.limits.max_league_exposure,
            "start_time": self.limits.max_start_bucket_exposure,
            "correlation": self.limits.max_correlated_exposure,
            "strategy": self.strategy_budgets.get(
                dimensions["strategy"], self.limits.default_strategy_budget
            ),
        }
        for dimension, cap in caps.items():
            used = aggregate["by"][dimension].get(dimensions[dimension], {}).get("gross", 0.0)
            approved = min(approved, math.floor(max(0.0, cap - used) * 100 / price))

        candidate = dict(proposal)
        candidate["size"] = approved
        liquidity_multiplier = self._liquidity_multiplier(candidate)
        available_loss = (
            self.limits.max_liquidity_adjusted_loss - aggregate["liquidity_adjusted_loss"]
        )
        approved = min(
            approved,
            math.floor(max(0.0, available_loss) * 100 / (price * liquidity_multiplier)),
        )
        if context.get("settlement_pending"):
            available = self.limits.max_settlement_exposure - aggregate["settlement_exposure"]
            approved = min(approved, math.floor(max(0.0, available) * 100 / price))
        if context.get("unresolved"):
            available = self.limits.max_unresolved_exposure - aggregate["unresolved_exposure"]
            approved = min(approved, math.floor(max(0.0, available) * 100 / price))

        turnover = sum(value for _timestamp, value in self._turnover)
        available_turnover = self.limits.max_turnover - turnover
        approved = min(approved, math.floor(max(0.0, available_turnover) * 100 / price))
        fee_spend = sum(value for _timestamp, value in self._fees)
        fee_room = self.limits.max_fee_budget - fee_spend - self._pending_fees(pending_orders)
        fee_per_contract = self._fee_per_contract(context)
        if fee_per_contract > 0:
            # Size to the remaining fee budget rather than rejecting on the
            # fee of the requested size, which other caps may already reduce.
            fee_capped = math.floor(max(0.0, fee_room) / fee_per_contract + 1e-9)
            if fee_capped <= 0:
                return PortfolioDecision(0, "fee_budget")
            approved = min(approved, fee_capped)
        elif fee_room < 0:
            return PortfolioDecision(0, "fee_budget")
        if approved <= 0:
            return PortfolioDecision(0, "portfolio_limit")
        return PortfolioDecision(min(requested, approved), None)

    def snapshot(
        self,
        positions: Iterable[Mapping[str, Any]],
        pending_orders: Iterable[Mapping[str, Any]],
        *,
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Return current exposures, budgets, drawdown, and cooldown state."""
        timestamp = time.time() if now is None else now
        self._prune(timestamp)
        pending_orders = list(pending_orders)
        result = self._aggregate(self._records(positions, pending_orders), timestamp)
        result.update({
            "turnover": sum(value for _timestamp, value in self._turnover),
            "fee_spend": sum(value for _timestamp, value in self._fees),
            "fee_reserved": self._pending_fees(pending_orders),
            "drawdown": max(0.0, self._equity_peak - self._equity),
            "consecutive_losses": self._consecutive_losses,
            "cooldown_remaining_seconds": max(0.0, self._cooldown_until - timestamp),
        })
        return result

    def export_state(self) -> Dict[str, Any]:
        """Return JSON-safe rolling state for crash-consistent ledger commits."""
        return {
            "turnover": list(self._turnover),
            "fees": list(self._fees),
            "equity": self._equity,
            "equity_peak": self._equity_peak,
            "consecutive_losses": self._consecutive_losses,
            "cooldown_until": self._cooldown_until,
        }

    def restore_state(self, state: Optional[Mapping[str, Any]]) -> None:
        """Restore a prior ledger snapshot and discard expired rolling samples."""
        state = state or {}
        self._turnover = deque(
            (float(timestamp), float(value))
            for timestamp, value in state.get("turnover", [])
        )
        self._fees = deque(
            (float(timestamp), float(value)) for timestamp, value in state.get("fees", [])
        )
        self._equity = float(state.get("equity", 0.0))
        self._equity_peak = float(state.get("equity_peak", self._equity))
        self._consecutive_losses = int(state.get("consecutive_losses", 0))
        self._cooldown_until = float(state.get("cooldown_until", 0.0))
        self._prune(time.time())
