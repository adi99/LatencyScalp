"""Book positions whose Kalshi markets settled.

The bot scalps, but a position can still reach its market's settlement: an
exit that never filled before close. Without this module such a position would sit in the ledger forever: once the exchange
pays it out and drops it, reconciliation sees a divergence and blocks all
trading, and a safe shutdown never finds the book flat.

``SettlementMonitor`` sweeps held positions, asks each venue whether the
market has settled, and books the final payout through the executor exactly
once (``TradeExecutor.book_settlement``). Until then, reconciliation asks
``is_settling`` before calling a position mismatch unsafe: a settling market
legitimately differs between exchange and ledger.

- Kalshi pays YES contracts ``settlement_value_dollars`` once a market is
  ``finalized``; ``closed``/``determined``/``disputed``/``amended`` markets are
  settling (a determination can still change).
  https://docs.kalshi.com/api-reference/market/get-market
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, Optional

from ..utils.logger import get_logger

logger = get_logger(__name__)

KALSHI_SETTLING = frozenset({"closed", "determined", "disputed", "amended", "finalized", "settled"})
KALSHI_FINAL = frozenset({"finalized", "settled"})


@dataclass(frozen=True)
class SettlementStatus:
    """``settling``: exchange and ledger may disagree. ``yes_payout_cents``: final, once known."""

    settling: bool
    yes_payout_cents: Optional[float] = None
    detail: str = ""


def _cents(value: Any) -> Optional[float]:
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if not amount.is_finite() or not 0 <= amount <= 1:
        return None
    return float(amount * 100)


class KalshiSettlements:
    """Settlement state of a Kalshi market from its REST record."""

    def __init__(self, client: Any):
        self.client = client

    async def status(self, ticker: str) -> SettlementStatus:
        market = await self.client.get_market(ticker, use_cache=False)
        status = str((market or {}).get("status") or "").lower()
        if status not in KALSHI_SETTLING:
            return SettlementStatus(False, detail=f"kalshi {status or 'unknown'}")
        payout = _cents(market.get("settlement_value_dollars"))
        if status in KALSHI_FINAL and payout is not None:
            return SettlementStatus(True, payout, f"kalshi {status} result={market.get('result')}")
        return SettlementStatus(True, detail=f"kalshi {status}")


class SettlementMonitor:
    """Sweep held positions and book the settled ones."""

    def __init__(
        self, executor: Any, position_manager: Any, *, kalshi: Optional[KalshiSettlements] = None,
        exit_monitor: Any = None,
        interval_seconds: float = 60.0, status_ttl_seconds: float = 15.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.executor = executor
        self.position_manager = position_manager
        self.kalshi = kalshi
        self.exit_monitor = exit_monitor
        self.interval_seconds = interval_seconds
        self.status_ttl_seconds = status_ttl_seconds
        self.clock = clock
        self._cache: Dict[str, tuple] = {}
        self._wake = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self.booked = 0

    async def status(self, ticker: str, *, fresh: bool = False) -> SettlementStatus:
        cached = self._cache.get(ticker)
        if cached and not fresh and self.clock() - cached[0] < self.status_ttl_seconds:
            return cached[1]
        resolver = self.kalshi
        if resolver is None:
            return SettlementStatus(False, detail="no settlement resolver")
        result = await resolver.status(ticker)
        self._cache[ticker] = (self.clock(), result)
        return result

    async def is_settling(self, ticker: str) -> bool:
        """Reconciliation probe: may exchange and ledger disagree on this market?"""
        result = await self.status(ticker)
        return result.settling or result.yes_payout_cents is not None

    async def sweep_once(self) -> int:
        """Book every held position whose market has a final payout; returns how many."""
        positions = await self.position_manager.get_all_positions()
        held = {(row["ticker"], row["side"]) for row in positions if row.get("size")}
        booked = 0
        for ticker, side in sorted(held):
            try:
                result = await self.status(ticker, fresh=True)
                if result.yes_payout_cents is None:
                    continue
                closed = await self.executor.book_settlement(
                    ticker, side, result.yes_payout_cents, source=result.detail, exit_monitor=self.exit_monitor,
                )
            except Exception:
                logger.exception("Could not settle %s %s; retrying next sweep", ticker, side)
                continue
            if closed:
                booked += 1
                self.booked += 1
        return booked

    def on_market_update(self, event: Dict[str, Any]) -> None:
        """Kalshi lifecycle event: check a closing or settling market without waiting."""
        message = event.get("msg") if isinstance(event.get("msg"), dict) else event
        event_type = str(message.get("event_type") or message.get("type") or "").lower()
        ticker = message.get("market_ticker") or message.get("ticker")
        if ticker and event_type in KALSHI_SETTLING:
            self._cache.pop(str(ticker), None)
            self._wake.set()

    async def _run(self) -> None:
        while True:
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=self.interval_seconds)
            except asyncio.TimeoutError:
                pass
            self._wake.clear()
            try:
                await self.sweep_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Settlement sweep failed")

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="settlement-monitor")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
