"""Book positions whose markets settled, and redeem resolved Polymarket shares.

The bot scalps, but a position can still reach its market's settlement: an
exit that never filled before close, or (on Polymarket) a remainder below the
market's minimum order size, which the order book refuses to sell. Without
this module such a position would sit in the ledger forever: once the exchange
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
- Polymarket pays each outcome token its resolution payout (USDC per share,
  $1/$0, or $0.50 each for a 50/50 resolution) once the condition is
  ``resolved``; winning shares must then be redeemed for pUSD.
  https://docs.polymarket.com/concepts/resolution
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, Optional, Set

from ..utils.logger import get_logger
from ..venues.tickers import asset_id_for, is_polymarket_ticker, polymarket_ticker

logger = get_logger(__name__)

SETTLEMENT_FILL_PREFIX = "settlement:"
KALSHI_SETTLING = frozenset({"closed", "determined", "disputed", "amended", "finalized", "settled"})
KALSHI_FINAL = frozenset({"finalized", "settled"})
# Resolution statuses once a proposal exists; "initialized" and "active" are live markets.
POLYMARKET_SETTLING = frozenset({"posed", "proposed", "challenged", "reproposed", "disputed",
                                 "arbitration", "resolved"})
# Retry a failed redemption no sooner than this.
REDEEM_RETRY_SECONDS = 600.0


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


class PolymarketSettlements:
    """Resolution of a Polymarket outcome, and redemption of resolved shares."""

    def __init__(self, gateway: Any, index: Any, *, clock: Callable[[], float] = time.monotonic):
        self.gateway = gateway
        self.index = index
        self.clock = clock
        self._redeem_failed_at: Dict[str, float] = {}
        self._redeemed: Set[str] = set()

    async def _locate(self, ticker: str) -> tuple:
        """(condition_id, outcome_index, resolved row?) from the index, else the Data API."""
        metadata = self.index.get_market_metadata(ticker) or {}
        condition, index = metadata.get("condition_id"), metadata.get("outcome_index")
        if condition and index is not None:
            return str(condition), int(index), False
        # A position restored after a restart may lack catalog metadata; its
        # Data API row carries both identifiers.
        asset = asset_id_for(ticker)
        for row in await self.gateway.positions():
            if str(row.get("asset_id")) == asset and row.get("condition_id") and row.get("outcome_index") is not None:
                return str(row["condition_id"]), int(row["outcome_index"]), resolved_position_row(row)
        return None, None, False

    async def status(self, ticker: str) -> SettlementStatus:
        condition, index, resolved_row = await self._locate(ticker)
        if condition is None:
            return SettlementStatus(False, detail="polymarket condition unknown")
        rows = await self.gateway.resolutions([condition])
        resolution = next((row for row in rows if str(row.get("condition_id")) == condition), rows[0] if rows else {})
        status = str(resolution.get("status") or "").lower()
        payouts = resolution.get("payouts")
        if status == "resolved" and payouts and 0 <= index < len(payouts):
            payout = _cents(payouts[index])
            if payout is not None:
                return SettlementStatus(True, payout, f"polymarket resolved payouts={list(payouts)}")
        return SettlementStatus(resolved_row or status in POLYMARKET_SETTLING, detail=f"polymarket {status or 'open'}")

    async def redeem(self, booked_tickers: Set[str], held_tickers: Set[str]) -> int:
        """Redeem winning shares of settlements the bot booked; returns redemptions sent.

        Only conditions with a booked settlement and no position still held
        (a held one would lose its Data API row, which may be needed to book
        it). Losing shares pay nothing and are left alone.
        """
        if not getattr(self.gateway, "can_redeem", False):
            return 0
        sent = 0
        for row in await self.gateway.positions():
            ticker = polymarket_ticker(str(row.get("asset_id")))
            condition = str(row.get("condition_id") or "")
            if (not condition or condition in self._redeemed or ticker not in booked_tickers
                    or ticker in held_tickers or not resolved_position_row(row)):
                continue
            try:
                value = Decimal(str(row.get("current_value") or 0))
            except (InvalidOperation, ValueError):
                value = Decimal(0)
            if value <= 0:
                continue
            failed_at = self._redeem_failed_at.get(condition)
            if failed_at is not None and self.clock() - failed_at < REDEEM_RETRY_SECONDS:
                continue
            try:
                outcome = await self.gateway.redeem(condition)
            except Exception as error:
                self._redeem_failed_at[condition] = self.clock()
                logger.warning("Polymarket redemption of %s failed (retrying in %.0fs): %s",
                               condition, REDEEM_RETRY_SECONDS, error)
                continue
            self._redeemed.add(condition)
            self._redeem_failed_at.pop(condition, None)
            sent += 1
            logger.info("Redeemed resolved Polymarket condition %s (%s pUSD): %s", condition, value, outcome)
        return sent


def resolved_position_row(row: Dict[str, Any]) -> bool:
    """A Data API position in a resolved market (losing ones report REDEEMABLE too)."""
    return bool(row.get("redeemable")) or str(row.get("status") or "").upper().startswith("REDEEMABLE")


class SettlementMonitor:
    """Sweep held positions; book settled ones; redeem what the bot booked."""

    def __init__(
        self, executor: Any, position_manager: Any, *, kalshi: Optional[KalshiSettlements] = None,
        polymarket: Optional[PolymarketSettlements] = None, exit_monitor: Any = None,
        interval_seconds: float = 60.0, status_ttl_seconds: float = 15.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.executor = executor
        self.position_manager = position_manager
        self.kalshi = kalshi
        self.polymarket = polymarket
        self.exit_monitor = exit_monitor
        self.interval_seconds = interval_seconds
        self.status_ttl_seconds = status_ttl_seconds
        self.clock = clock
        self._cache: Dict[str, tuple] = {}
        self._wake = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self.booked = 0

    def _resolver(self, ticker: str):
        return self.polymarket if is_polymarket_ticker(ticker) else self.kalshi

    async def status(self, ticker: str, *, fresh: bool = False) -> SettlementStatus:
        cached = self._cache.get(ticker)
        if cached and not fresh and self.clock() - cached[0] < self.status_ttl_seconds:
            return cached[1]
        resolver = self._resolver(ticker)
        if resolver is None:
            return SettlementStatus(False, detail="no resolver for venue")
        result = await resolver.status(ticker)
        self._cache[ticker] = (self.clock(), result)
        return result

    async def is_settling(self, ticker: str) -> bool:
        """Reconciliation probe: may exchange and ledger disagree on this market?"""
        result = await self.status(ticker)
        return result.settling or result.yes_payout_cents is not None

    def booked_tickers(self) -> Set[str]:
        """Tickers with a booked settlement, from the ledger's fill IDs (survives restarts)."""
        booked = set()
        for fill_id in getattr(self.executor, "processed_fill_ids", ()):
            if isinstance(fill_id, str) and fill_id.startswith(SETTLEMENT_FILL_PREFIX):
                booked.add(fill_id[len(SETTLEMENT_FILL_PREFIX):].rsplit(":", 1)[0])
        return booked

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
        if self.polymarket is not None:
            try:
                # Held after this sweep's bookings: a position just booked is redeemable now.
                still_held = {row["ticker"] for row in await self.position_manager.get_all_positions()
                              if row.get("size")}
                await self.polymarket.redeem(self.booked_tickers(), still_held)
            except Exception:
                logger.exception("Polymarket redemption sweep failed")
        return booked

    def on_market_update(self, event: Dict[str, Any]) -> None:
        """Kalshi lifecycle event: check a closing or settling market without waiting."""
        message = event.get("msg") if isinstance(event.get("msg"), dict) else event
        event_type = str(message.get("event_type") or message.get("type") or "").lower()
        ticker = message.get("market_ticker") or message.get("ticker")
        if ticker and event_type in KALSHI_SETTLING:
            self._cache.pop(str(ticker), None)
            self._wake.set()

    def on_polymarket_resolved(self, tickers) -> None:
        """Polymarket said these outcomes' market resolved: sweep without waiting."""
        for ticker in tickers:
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
