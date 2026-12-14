"""Position and risk management."""

import asyncio
import math
import copy
from dataclasses import dataclass
from decimal import Decimal
from ..utils.fixed_point import quantity, contract_sum
from typing import Callable, Dict, List, Mapping, Optional, Any
from datetime import datetime, timezone
from ..utils.logger import get_logger
from .entry_drop import valid_drop_percent

logger = get_logger(__name__)

# Exit-monitor state saved with a position so a restart keeps it.
EXIT_STATE_FIELDS = ('stop_reference', 'maker_exit_attempted', 'urgent_exit')


@dataclass
class _PositionAccounting:
    """Exact held cost in cents; never reconstruct it from a float average."""

    cost_cents: Decimal
    realized_pnl: Decimal = Decimal("0")


class PositionManager:
    """Manage positions and risk with thread-safe atomic updates."""
    
    def __init__(
        self,
        max_total_exposure: float,
        max_correlated_exposure: float,
        portfolio_risk=None,
        bankroll: Optional[float] = None,
        fee_coefficient: float = 0.07,
        max_urgent_exit_exposure: float = 100.0,
        *,
        max_entry_bankroll_fraction: float = 1.0,
        fixed_entry_cash_fraction: Optional[float] = None,
        kelly_divisor: int = 4,
    ):
        """
        Initialize position manager.

        Args:
            max_total_exposure: Maximum total exposure in dollars
            max_correlated_exposure: Maximum exposure to correlated events
            bankroll: Cash available for sizing before a venue balance is known
            fee_coefficient: Kalshi taker fee coefficient (fee = c x P x (1 - P)
                per contract), used to keep an order and its entry fee within
                the account's cash
            max_entry_bankroll_fraction: Fee-inclusive cap for Kelly buys
            fixed_entry_cash_fraction: Fee-inclusive share of cash to use instead of Kelly
            kelly_divisor: Share of the Kelly stake to bet: 1 full, 2 half, 4 quarter
        """
        self.max_total_exposure = max_total_exposure
        self.max_correlated_exposure = max_correlated_exposure
        self.bankroll = max_total_exposure if bankroll is None else bankroll
        if isinstance(max_entry_bankroll_fraction, bool) or not 0.0001 <= max_entry_bankroll_fraction <= 1.0:
            raise ValueError('Invalid maximum bankroll fraction per entry')
        if fixed_entry_cash_fraction is not None and (
            isinstance(fixed_entry_cash_fraction, bool) or not 0.0001 <= fixed_entry_cash_fraction <= 1.0
        ):
            raise ValueError('Invalid fixed cash fraction per entry')
        if kelly_divisor not in (1, 2, 4) or isinstance(kelly_divisor, bool):
            raise ValueError('Kelly divisor must be 1 (full), 2 (half) or 4 (quarter)')
        self.kelly_divisor = kelly_divisor
        self.use_kelly = fixed_entry_cash_fraction is None
        self.max_entry_bankroll_fraction = Decimal(str(max_entry_bankroll_fraction))
        self.entry_cash_fraction = Decimal(str(
            max_entry_bankroll_fraction if self.use_kelly else fixed_entry_cash_fraction
        ))
        if not math.isfinite(max_urgent_exit_exposure) or max_urgent_exit_exposure <= 0:
            raise ValueError('Invalid urgent exit exposure cap')
        self.max_urgent_exit_exposure = max_urgent_exit_exposure
        self.fee_coefficient = fee_coefficient
        # Exact entry fee in dollars of one order: (ticker, price cents, size).
        # Set by the bot to the market-aware FeeCalculator; without it the
        # cash cap estimates fees with ``fee_coefficient``.
        self.order_fee: Optional[Callable[[str, int, int], float]] = None
        # Cash at the last balance read and the cumulative local cash flow at
        # that point. Flows use actual fill proceeds/costs and fees, not basis.
        # Empty until balances are read: no cash cap applies.
        self._venue_cash: Dict[str, tuple[Decimal, Decimal]] = {}
        self._venue_cash_observed_at = {}
        # Process-local, like the balance baseline; restart reconciliation
        # establishes a new baseline before entries resume.
        self._venue_cash_flow: Dict[str, Decimal] = {}
        self.market_shards: Dict[str, int] = {}
        self.enforce_shard_cash = True
        # Last bankroll read from the accounts (None before the first read).
        self._account_bankroll: Optional[float] = None
        self.portfolio_risk = portfolio_risk
        self._daily_pnl_day = self._utc_day()
        
        # Track positions
        self.positions: Dict[str, Dict] = {}
        self._position_accounting: Dict[str, _PositionAccounting] = {}

        # Track queued/accepted orders before fills update positions. These
        # reservations prevent bursty signals from repeatedly sizing against
        # the same still-available capital.
        self.pending_orders: Dict[str, Dict[str, Any]] = {}
        
        # Track trades
        self.trades: List[Dict] = []
        
        # Track daily P&L
        self._daily_pnl = Decimal("0")
        self._daily_fees = Decimal("0")
        self.daily_trades = 0
        
        # Thread-safe locks for atomic operations
        # Use per-ticker locks to allow concurrent updates to different positions
        self._position_locks: Dict[str, asyncio.Lock] = {}
        self._global_lock = asyncio.Lock()  # For operations affecting multiple positions

    @property
    def daily_pnl(self) -> float:
        """Keep the public dollar amount numeric without accumulating float drift."""
        self._rollover_daily_pnl_if_needed()
        return float(self._daily_pnl)

    @daily_pnl.setter
    def daily_pnl(self, value: float) -> None:
        self._daily_pnl = Decimal(str(value))

    @staticmethod
    def _utc_day() -> str:
        """Return the accounting-day key used by the persisted loss limit."""
        return datetime.now(timezone.utc).date().isoformat()

    def _rollover_daily_pnl_if_needed(self) -> None:
        """Reset realized P&L exactly once when the UTC trading day changes."""
        current_day = self._utc_day()
        if current_day == self._daily_pnl_day:
            return
        self._daily_pnl_day = current_day
        self._daily_pnl = Decimal("0")
        self._daily_fees = Decimal("0")
        self.daily_trades = 0
    
    @staticmethod
    def _exposure(size: int, price: float) -> float:
        """Return dollar exposure for contracts priced in cents."""
        return float(Decimal(str(price)) * Decimal(str(size)) / 100)

    @staticmethod
    def _correlation_key(ticker: str) -> str:
        """
        Return a conservative event-level key for correlated exposure.

        Kalshi sports market tickers commonly append the outcome/team after the
        event ticker, e.g. ``KXNBA-26MAY11GSWLAL-GSW``. Removing that final
        suffix groups both teams from the same event together.
        """
        parts = (ticker or "").split("-")
        if len(parts) >= 3:
            return "-".join(parts[:-1])
        return ticker

    @staticmethod
    def _position_key(ticker: str, side: str) -> str:
        """Return the side-specific local position key."""
        return f"{ticker}:{side}"

    def _filled_cost_cents_unlocked(self) -> Decimal:
        return sum(
            (basis.cost_cents for basis in self._position_accounting.values()),
            Decimal("0"),
        )

    def _pending_buy_cost_cents_unlocked(self) -> Decimal:
        return sum((
            Decimal(str(order['price'])) * Decimal(str(order['size']))
            for order in self.pending_orders.values()
            if order.get('action') == "buy"
        ), Decimal("0"))

    def _pending_buy_exposure_unlocked(self) -> float:
        return float(self._pending_buy_cost_cents_unlocked() / 100)

    @staticmethod
    def _venue(ticker: Optional[str]) -> str:
        return "kalshi"

    def _entry_cost(self, ticker, price, size, risk_context) -> Decimal:
        """Fee-inclusive buy cost in dollars for the actual remaining quantity."""
        unit_price = Decimal(str(price)) / 100
        count = Decimal(str(size))
        if self.order_fee is not None:
            fee = Decimal(str(self.order_fee(ticker, price, size)))
        else:
            per_contract = (risk_context or {}).get('estimated_fee_per_contract')
            if per_contract is None:
                per_contract = Decimal(str(self.fee_coefficient)) * unit_price * (1 - unit_price)
            fee = Decimal(str(per_contract)) * count
        return unit_price * count + fee

    def _venue_pending_cents_unlocked(self, venue: str, *, exclude=None) -> Decimal:
        """Principal and fees reserved for pending buys, in cents."""
        return sum((
            self._entry_cost(order['ticker'], order['price'], order['size'], order.get('risk_context')) * 100
            for order_id, order in self.pending_orders.items()
            if order_id != exclude and order.get('action') == "buy" and (
                self._venue(order.get('ticker')) == venue or self._cash_bucket(order.get('ticker')) == venue)
        ), Decimal("0"))

    def set_venue_cash(self, cash_dollars: Mapping[str, float]) -> None:
        """Record each venue's cash so no order spends more than its venue holds.

        Actual cash movements since the read are applied, and
        pending buys remain reserved even when a new balance arrives.
        """
        for venue, cash in cash_dollars.items():
            if isinstance(cash, bool) or not isinstance(cash, (int, float)) or not math.isfinite(cash):
                raise ValueError(f"Invalid {venue} cash: {cash!r}")
            self._venue_cash[venue] = (
                Decimal(str(max(0.0, float(cash)))), self._venue_cash_flow.get(venue, Decimal("0")),
            )
            self._venue_cash_observed_at[venue] = datetime.now().timestamp()

    def register_market_shard(self, ticker: str, index: int) -> None:
        from ..kalshi.sharding import exchange_index
        index = exchange_index(index)
        if ticker in self.market_shards and self.market_shards[ticker] != index:
            raise ValueError('Conflicting reservation shard')
        self.market_shards[ticker] = index

    def _cash_bucket(self, ticker):
        if self.enforce_shard_cash and ticker in self.market_shards:
            return f'kalshi:{self.market_shards[ticker]}'
        return self._venue(ticker)

    def set_shard_cash(self, cash):
        from ..kalshi.sharding import exchange_index
        validated = {}
        for index, value in cash.items():
            # JSON persistence can stringify dictionary keys.
            index = int(index) if isinstance(index, str) and index.isdecimal() else index
            exchange_index(index)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
                raise ValueError('Invalid Kalshi shard cash')
            validated[f'kalshi:{index}'] = value
        # A shard absent from a new snapshot must not retain spendable cash.
        for key in list(self._venue_cash):
            if key.startswith('kalshi:'):
                self._venue_cash.pop(key)
        self.set_venue_cash(validated)

    async def cash_evidence(self):
        async with self._global_lock:
            return {venue: {'available': self._venue_cash_available_unlocked(venue),
                            'observed_at': self._venue_cash_observed_at.get(venue)}
                    for venue in {'kalshi', *self._venue_cash}}

    async def shard_reservations_funded(self, ticker: str) -> bool:
        """Recheck after balance refreshes and token waits, without releasing intent."""
        async with self._global_lock:
            if not self.enforce_shard_cash or ticker not in self.market_shards:
                return True
            bucket = self._cash_bucket(ticker)
            known = self._venue_cash.get(bucket)
            if known is None:
                return False
            cash, flow_at_read = known
            available = cash + self._venue_cash_flow.get(bucket, Decimal('0')) - flow_at_read
            return available >= self._venue_pending_cents_unlocked(bucket) / 100

    async def entry_cash_budget_covers(self, client_order_id: str) -> bool:
        """Recheck the saved percentage against current cash without counting this order twice."""
        async with self._global_lock:
            order = self.pending_orders.get(client_order_id)
            if order is None:
                return False
            ticker = order['ticker']
            cash = self._venue_cash_available_unlocked(self._venue(ticker), exclude=client_order_id)
            if cash is None:
                cash = self.bankroll
            budget = Decimal(str(cash)) * self.entry_cash_fraction
            return self._entry_cost(ticker, order['price'], order['size'], order.get('risk_context')) <= budget

    def _venue_cash_available_unlocked(self, venue: str, *, exclude=None) -> Optional[float]:
        """Dollars a new order on ``venue`` may spend; None when no read yet."""
        known = self._venue_cash.get(venue)
        if known is None:
            return 0.0 if venue.startswith('kalshi:') else None
        cash, flow_at_read = known
        flow_since = self._venue_cash_flow.get(venue, Decimal("0")) - flow_at_read
        pending = self._venue_pending_cents_unlocked(venue, exclude=exclude) / 100
        return float(max(Decimal("0"), cash + flow_since - pending))

    def _record_venue_cash_flow_unlocked(self, ticker: str, dollars: Decimal) -> None:
        venue = self._venue(ticker)
        self._venue_cash_flow[venue] = self._venue_cash_flow.get(venue, Decimal("0")) + dollars
        bucket = self._cash_bucket(ticker)
        if bucket != venue:
            self._venue_cash_flow[bucket] = self._venue_cash_flow.get(bucket, Decimal('0')) + dollars

    def _total_exposure_unlocked(self, include_pending: bool = True) -> float:
        total = self._filled_cost_cents_unlocked()
        if include_pending:
            total += self._pending_buy_cost_cents_unlocked()
        return float(total / 100)

    def _correlated_exposure_unlocked(
        self,
        correlation_key: str,
        include_pending: bool = True
    ) -> float:
        total = Decimal("0")
        for key, pos in self.positions.items():
            if self._correlation_key(pos.get('ticker')) == correlation_key:
                total += self._position_accounting[key].cost_cents

        if include_pending:
            for order in self.pending_orders.values():
                if (
                    order.get('action') == "buy" and
                    order.get('correlation_key') == correlation_key
                ):
                    total += Decimal(str(order['price'])) * Decimal(str(order['size']))

        return float(total / 100)

    def _calculate_position_size_unlocked(
        self,
        ticker: str,
        edge: float,
        price: int,
        requested_size: Optional[int] = None,
        kelly_divisor: Optional[int] = None,
    ) -> int:
        if edge <= 0 or not 0 < price < 100:
            return 0

        total_exposure = self._total_exposure_unlocked(include_pending=True)
        total_available = self.max_total_exposure - total_exposure

        correlation_key = self._correlation_key(ticker)
        correlated_exposure = self._correlated_exposure_unlocked(
            correlation_key,
            include_pending=True
        )
        correlated_available = self.max_correlated_exposure - correlated_exposure
        available_capital = min(total_available, correlated_available)
        if available_capital <= 0:
            return 0

        cost_per_contract = price / 100
        # For a binary contract costing p that settles with probability q,
        # settlement Kelly stakes (q - p) / (1 - p) of bankroll on premium.
        #
        # ``edge`` is not q - p. Callers pass the scalp edge: fair value minus
        # the ask, minus the spread paid on exit, minus estimated round-trip
        # fees per contract (main.py's exit-adjusted edge; admission passes
        # the edge after fee rounding at the order's size). It is smaller
        # than q - p, so this formula only borrows the settlement Kelly
        # shape; it is not the Kelly optimum for either the scalp or holding
        # to settlement.
        #
        # The (1 - p) denominator prices the worst case as losing the whole
        # premium. Scalps normally exit near MAX_LOSS_CENTS, but a score or
        # injury can gap the price through the stop. Combined with
        # quarter Kelly this sizing is a heuristic bound, not a derived
        # optimum. The cash balance sets the sizing base; exposure caps the result.
        divisor = self.kelly_divisor if kelly_divisor is None else kelly_divisor
        kelly_sizing = self.use_kelly or kelly_divisor is not None
        cash_fraction = self.entry_cash_fraction if kelly_divisor is None else self.max_entry_bankroll_fraction
        venue = self._venue(ticker)
        account_cash = self._venue_cash_available_unlocked(venue)
        bankroll = self.bankroll if account_cash is None else account_cash
        size = int(available_capital / cost_per_contract)
        if kelly_sizing:
            kelly = (edge / (1.0 - cost_per_contract)) / divisor
            size = min(size, self._whole(kelly * bankroll / cost_per_contract))
        if requested_size is not None:
            size = min(size, requested_size)

        # Apply the single-order budget and cash cap to the same fee-inclusive cost.
        budget = Decimal(str(bankroll)) * cash_fraction
        bucket = self._cash_bucket(ticker)
        if bucket != venue:
            budget = min(budget, Decimal(str(self._venue_cash_available_unlocked(bucket))))
        return self._cash_affordable_size(ticker, price, size, budget)
    
    def _cash_affordable_size(self, ticker: str, price: int, size: int, cash: Decimal | float) -> int:
        """Largest size up to ``size`` whose cost plus entry fee fits in ``cash``.

        With ``order_fee`` the fee is the market's own, rounded up per order
        as Kalshi charges it, so a fee multiplier above 1 or rounding on a
        small order cannot push the order past the cash. Without it the fee
        is estimated, unrounded, from ``fee_coefficient``.
        """
        cash_dec = Decimal(str(cash))
        if size <= 0 or not cash_dec.is_finite() or cash_dec <= 0:
            return 0
        if self.order_fee is None:
            p = price / 100
            return min(size, self._whole(float(cash_dec) / (p + self.fee_coefficient * p * (1 - p))))

        def fits(count: int) -> bool:
            return self._entry_cost(ticker, price, count, None) <= cash_dec

        if fits(size):
            return size
        # Cost rises with size, so binary-search the largest affordable size.
        low, high = 0, size
        while low < high:
            mid = (low + high + 1) // 2
            if fits(mid):
                low = mid
            else:
                high = mid - 1
        return low

    def set_bankroll(self, dollars: float, *, exposure_limit: Optional[float] = None) -> None:
        """Record cash for sizing and the separate ceiling for portfolio exposure."""
        if isinstance(dollars, bool) or not isinstance(dollars, (int, float)) or not math.isfinite(dollars):
            raise ValueError(f"Invalid bankroll: {dollars!r}")
        if exposure_limit is not None and (not math.isfinite(exposure_limit) or exposure_limit < 0):
            raise ValueError(f"Invalid exposure limit: {exposure_limit!r}")
        dollars = max(0.0, float(dollars))
        previous = self._account_bankroll
        # Log the first balance and material cash changes.
        material = previous is None or abs(dollars - previous) >= 0.05 * max(previous, 1.0)
        (logger.info if material else logger.debug)(
            "Bankroll set to $%.2f from account balances", dollars,
        )
        self._account_bankroll = dollars
        self.bankroll = dollars
        self.max_total_exposure = dollars if exposure_limit is None else exposure_limit

    @staticmethod
    def _whole(contracts: float) -> int:
        """Whole contracts, tolerating float error (15 / 0.6 is 24.999...)."""
        return max(0, int(contracts + 1e-9))

    async def calculate_position_size(
        self,
        ticker: str,
        edge: float,
        price: int,
        *,
        risk_context: Optional[Dict[str, Any]] = None,
    ) -> int:
        """
        Calculate the entry size (thread-safe with consistent locking).
        
        LOCKING STRATEGY:
        - Uses global lock for ALL operations to prevent race conditions
        - Ensures atomic read-calculate-check sequence
        - Prevents position modifications during calculation
        
        Args:
            ticker: Market ticker
            edge: Edge as decimal
            price: Price in cents
            risk_context: Optional routing preview context. Applies portfolio
                limits without reserving capital; admission checks them again.

        Returns:
            Number of contracts to trade
        """
        # Use global lock for entire calculation to ensure atomicity
        # This prevents race conditions where positions change mid-calculation
        async with self._global_lock:
            size = self._calculate_position_size_unlocked(
                ticker=ticker,
                edge=edge,
                price=price,
            )
            if risk_context is not None and self.portfolio_risk is not None and size > 0:
                decision = self.portfolio_risk.assess_entry(
                    positions=self.positions.values(),
                    pending_orders=self.pending_orders.values(),
                    proposal={'ticker': ticker, 'side': 'yes', 'action': 'buy',
                              'size': size, 'price': price, 'risk_context': risk_context},
                )
                size = min(size, decision.approved_size)
            return size

    async def kelly_sizes(self, ticker: str, edge: float, price: int) -> Dict[str, int]:
        """What full, half and quarter Kelly would buy now, under the same caps.

        Recorded with every entry, whichever mode trades, so a run can be
        compared across the three: each trade's per-contract result times
        each size. Exposure, cash and the per-entry bankroll cap apply; the
        later liquidity and per-minute caps are applied by the caller.
        """
        async with self._global_lock:
            return {
                name: self._calculate_position_size_unlocked(
                    ticker=ticker, edge=edge, price=price, kelly_divisor=divisor)
                for name, divisor in (("full_kelly", 1), ("half_kelly", 2), ("quarter_kelly", 4))
            }

    async def reserve_pending_order(
        self,
        *,
        client_order_id: str,
        ticker: str,
        side: str,
        action: str,
        size: int,
        price: int,
        edge: float,
        max_pending_orders: Optional[int] = None,
        max_pending_notional: Optional[float] = None,
        risk_context: Optional[Dict[str, Any]] = None,
        hard_risk=None,
    ) -> int:
        """
        Reserve risk for an order before it leaves the queue.

        Buy orders are checked against total, per-ticker, correlated, and
        concurrent pending-order limits. Sell orders are tracked so they count
        as outstanding orders, but they do not consume additional buy exposure.

        Returns the approved size, which may be smaller than requested. A zero
        return means the order should not be queued.
        """
        if size <= 0:
            return 0

        async with self._global_lock:
            if client_order_id in self.pending_orders:
                return self.pending_orders[client_order_id].get('size', 0)

            if action == "buy":
                from .urgent_exit import entry_block_reason
                if entry_block_reason(self.positions.values(), ticker, self.max_urgent_exit_exposure):
                    return 0
                pending_buys = sum(
                    1 for order in self.pending_orders.values()
                    if order.get('action') == "buy"
                )
                if max_pending_orders is not None and pending_buys >= max_pending_orders:
                    logger.warning(
                        f"Pending buy order limit reached "
                        f"({pending_buys}/{max_pending_orders}); rejecting {ticker}"
                    )
                    return 0

                portfolio_size = size
                if self.portfolio_risk is not None:
                    decision = self.portfolio_risk.assess_entry(
                        positions=self.positions.values(),
                        pending_orders=self.pending_orders.values(),
                        proposal={
                            'ticker': ticker, 'side': side, 'action': action,
                            'size': size, 'price': price,
                            'risk_context': dict(risk_context or {}),
                        },
                    )
                    portfolio_size = decision.approved_size
                    if portfolio_size <= 0:
                        logger.warning(
                            "Portfolio risk rejected %s: %s",
                            ticker, decision.reason,
                        )
                        return 0

                approved_size = self._calculate_position_size_unlocked(
                    ticker=ticker,
                    edge=edge,
                    price=price,
                    requested_size=portfolio_size,
                )
                if self.enforce_shard_cash and ticker in self.market_shards:
                    cash = self._venue_cash_available_unlocked(self._cash_bucket(ticker))
                    if self.order_fee is not None:
                        approved_size = (0 if cash is None else
                                         self._cash_affordable_size(ticker, price, approved_size, cash))
                    else:
                        fee = Decimal(str((risk_context or {}).get('estimated_fee_per_contract', 0)))
                        if not fee.is_finite() or fee < 0:
                            return 0
                        cost = Decimal(str(price)) / 100 + fee
                        approved_size = min(approved_size, max(0, int(Decimal(str(cash)) / cost)))
                exposure = self._exposure(approved_size, price)
                pending_notional = sum(
                    float(order.get('exposure', 0.0))
                    for order in self.pending_orders.values()
                    if order.get('action') == "buy"
                )
                if (
                    max_pending_notional is not None
                    and pending_notional + exposure > max_pending_notional
                ):
                    logger.warning(
                        "Pending buy notional limit reached ($%.2f/$%.2f); rejecting %s",
                        pending_notional, max_pending_notional, ticker,
                    )
                    return 0
            else:
                position_key = self._position_key(ticker, side)
                held_size = self.positions.get(position_key, {}).get('size', 0)
                pending_sell_size = sum(
                    order.get('size', 0)
                    for order in self.pending_orders.values()
                    if (
                        order.get('action') == "sell" and
                        order.get('ticker') == ticker and
                        order.get('side') == side
                    )
                )
                sellable_size = max(contract_sum(held_size, -pending_sell_size), 0)
                approved_size = min(size, sellable_size)
                if approved_size <= 0:
                    logger.warning(
                        f"No sellable {side.upper()} position available for {ticker}; "
                        f"held={held_size}, pending_sell={pending_sell_size}, requested={size}"
                    )
                    return 0
                exposure = 0.0

            if approved_size <= 0:
                return 0

            if action == 'buy' and hard_risk is not None:
                reason = hard_risk.reject_reason(
                    size=approved_size, price_cents=price,
                    pending_orders=self.pending_orders.values(),
                )
                if reason:
                    logger.warning('Hard risk rejected %s: %s', ticker, reason)
                    return 0

            self.pending_orders[client_order_id] = {
                'client_order_id': client_order_id,
                'ticker': ticker,
                'side': side,
                'action': action,
                'size': approved_size,
                'price': price,
                'edge': edge,
                'exposure': exposure,
                'correlation_key': self._correlation_key(ticker),
                'risk_context': dict(risk_context or {}),
                'exchange_index': self.market_shards.get(ticker),
                'created_at': datetime.now()
            }

            return approved_size

    async def release_pending_order(
        self,
        client_order_id: str,
        filled_size: Optional[int] = None
    ):
        """Release all or part of a pending order reservation."""
        async with self._global_lock:
            order = self.pending_orders.get(client_order_id)
            if not order:
                return

            if filled_size is None or filled_size >= order.get('size', 0):
                self.pending_orders.pop(client_order_id, None)
                return

            remaining_size = max(contract_sum(order.get('size', 0), -filled_size), 0)
            if remaining_size <= 0:
                self.pending_orders.pop(client_order_id, None)
                return

            order['size'] = remaining_size
            order['exposure'] = (
                self._exposure(remaining_size, order['price'])
                if order.get('action') == "buy"
                else 0.0
            )

    async def get_pending_orders(self) -> List[Dict[str, Any]]:
        """Get pending order reservations (thread-safe snapshot)."""
        async with self._global_lock:
            return [order.copy() for order in self.pending_orders.values()]
    
    async def add_position(
        self,
        ticker: str,
        side: str,
        size: int,
        price: float,
        edge: float,
        pinnacle_target_price: Optional[int] = None,
        client_order_id: Optional[str] = None,
        risk_context: Optional[Dict[str, Any]] = None,
        entry_fee: Optional[float] = None,
        matched_at: Optional[float] = None,
        entry_fees_known: bool = False,
    ):
        """
        Add or update a position (ATOMIC operation).
        
        Args:
            ticker: Market ticker
            side: "yes" or "no"
            size: Number of contracts
            price: Entry price in cents
            edge: Edge at entry
            pinnacle_target_price: Pinnacle fair value in cents (for exit monitoring)
            client_order_id: Client order ID for tracking
        """
        async with self._global_lock:
            position_key = self._position_key(ticker, side)
            fill_cost = Decimal(str(price)) * Decimal(str(size))
            # Timezone-aware UTC: local wall-clock times jump at daylight-
            # saving changes, which would distort hold-time limits.
            now = datetime.now(timezone.utc)
            if (isinstance(matched_at, (int, float)) and not isinstance(matched_at, bool)
                    and math.isfinite(matched_at) and matched_at > 0):
                # Confirmation/reconciliation must never grant a new hold window.
                now = datetime.fromtimestamp(min(matched_at, now.timestamp()), timezone.utc)
            lot = {'size': size, 'entry_time': now}
            drop = valid_drop_percent((risk_context or {}).get('pinnodds_drop_pct'))
            if drop is not None:
                lot['pinnodds_drop_pct'] = drop
            if position_key not in self.positions:
                self._position_accounting[position_key] = _PositionAccounting(fill_cost)
                self.positions[position_key] = {
                    'ticker': ticker,
                    'side': side,
                    'size': size,
                    'entry_price': float(price),
                    'entry_edge': edge,
                    'entry_time': now,
                    'lots': [lot],
                    'realized_pnl': 0.0,
                    'pinnacle_target_price': pinnacle_target_price,
                    'client_order_id': client_order_id,
                    'position_id': client_order_id,
                    'lifetime_entry_quantity': size,
                    'entry_fees_known': entry_fees_known and entry_fee is not None,
                    'risk_context': dict(risk_context or {}),
                }
            else:
                # Update existing position (ATOMIC)
                pos = self.positions[position_key]
                
                # Add actual fill cost, not the rounded/display average of prior fills.
                basis = self._position_accounting[position_key]
                basis.cost_cents += fill_cost
                total_size = contract_sum(pos['size'], size)
                
                pos['size'] = total_size
                pos['lifetime_entry_quantity'] = contract_sum(pos.get('lifetime_entry_quantity', pos['size'] - size), size)
                pos['entry_fees_known'] = (pos.get('entry_fees_known') is True
                                          and entry_fees_known and entry_fee is not None)
                pos['entry_price'] = float(basis.cost_cents / Decimal(str(total_size)))
                # Each add keeps its own entry time so the hold-time limit
                # applies per lot rather than from the first entry.
                pos.setdefault('lots', []).append(lot)
                pos['lots'].sort(key=lambda lot: lot['entry_time'])
                pos['entry_time'] = pos['lots'][0]['entry_time']
                
                # Update target price if provided
                if pinnacle_target_price is not None:
                    pos['pinnacle_target_price'] = pinnacle_target_price
                from .execution_value import verification_cohort
                previous_cohort = verification_cohort(pos.get('risk_context'))
                next_cohort = verification_cohort(risk_context)
                previous_execution = ((pos.get('risk_context') or {}).get('execution_value') or {}).get('execution_cohort')
                next_execution = ((risk_context or {}).get('execution_value') or {}).get('execution_cohort')
                if risk_context:
                    pos['risk_context'] = dict(risk_context)
                if previous_execution != next_execution:
                    context = pos.setdefault('risk_context', {})
                    context['execution_value'] = dict(context.get('execution_value') or {}, execution_cohort=None)
                if previous_cohort != next_cohort or previous_cohort == 'mixed':
                    pos.setdefault('risk_context', {})
                    pos['risk_context']['verification_cohort'] = (
                        previous_cohort if previous_cohort == next_cohort else 'mixed')

            if entry_fee is not None:
                pos = self.positions[position_key]
                pos['remaining_entry_fees'] = str(
                    Decimal(str(pos.get('remaining_entry_fees', '0'))) + Decimal(str(entry_fee))
                )
            self._record_venue_cash_flow_unlocked(ticker, -fill_cost / 100)
            
            logger.info(f"Position updated: {ticker} {side} {size}@{price}")
    
    def set_exit_state(self, ticker: str, side: str, **fields: Any) -> None:
        """Record exit-monitor state on an open position so it is saved with it.

        Only EXIT_STATE_FIELDS are accepted. Synchronous and lock-free: it sets
        fields of one position dict with no await in between, so it cannot
        interleave with a locked update. A missing position is ignored.
        """
        unknown = set(fields) - set(EXIT_STATE_FIELDS)
        if unknown:
            raise ValueError(f"Unknown exit state field(s): {sorted(unknown)}")
        position = self.positions.get(self._position_key(ticker, side))
        if position is not None:
            position.update(fields)

    async def urgent_entry_block_reason(self, ticker: str) -> Optional[str]:
        from .urgent_exit import entry_block_reason
        async with self._global_lock:
            return entry_block_reason(self.positions.values(), ticker, self.max_urgent_exit_exposure)

    def require_urgent_exit(self, ticker: str, side: str, reason: str, size: float):
        """Called under the executor fill lock, before durable intent is committed."""
        from .urgent_exit import requirement
        position = self.positions.get(self._position_key(ticker, side))
        if position is None:
            return None
        state = requirement(position.get('urgent_exit'), reason, size, position['size'])
        position['urgent_exit'] = state
        return state

    async def close_position(
        self,
        ticker: str,
        exit_price: float,
        size: Optional[int] = None,
        side: Optional[str] = None,
        *,
        cash_received: bool = True,
        exit_fee: float = 0.0,
    ) -> float:
        """
        Close a position (fully or partially) - ATOMIC operation.
        
        Args:
            ticker: Market ticker
            exit_price: Exit price in cents
            size: Number of contracts to close (None = close all)
            cash_received: False for settlement bookkeeping; the next balance
                read confirms payout cash.
            exit_fee: Already-booked fee for this sell fill, used only to
                classify its net result for the portfolio loss streak.
            
        Returns:
            Realized P&L
        """
        async with self._global_lock:
            position_key = None
            if side:
                position_key = self._position_key(ticker, side)
            else:
                matches = [
                    key for key, position in self.positions.items()
                    if position.get('ticker') == ticker
                ]
                if len(matches) == 1:
                    position_key = matches[0]
                elif len(matches) > 1:
                    logger.error(
                        f"Cannot close {ticker} without side; multiple side-specific positions exist"
                    )
                    return 0.0

            if not position_key or position_key not in self.positions:
                logger.warning(f"No position found for {ticker}")
                return 0.0
            
            pos = self.positions[position_key]
            requested_close_size = size if size is not None else pos['size']
            if requested_close_size <= 0:
                return 0.0

            close_size = min(requested_close_size, pos['size'])
            if requested_close_size > pos['size']:
                logger.warning(
                    f"Close size {requested_close_size} exceeds held size {pos['size']} "
                    f"for {ticker} {pos.get('side')}; capping to held size"
                )
            
            # Allocate average cost proportionally. The final exit consumes the
            # entire remaining basis, including any Decimal division residual.
            basis = self._position_accounting[position_key]
            entry_cost_cents = (
                basis.cost_cents if close_size == pos['size']
                else basis.cost_cents * Decimal(str(close_size)) / Decimal(str(pos['size']))
            )
            pnl = (Decimal(str(exit_price)) * Decimal(str(close_size)) - entry_cost_cents) / 100
            if cash_received:
                self._record_venue_cash_flow_unlocked(
                    ticker, Decimal(str(exit_price)) * Decimal(str(close_size)) / 100,
                )
            
            self._rollover_daily_pnl_if_needed()
            self._daily_pnl += pnl
            remaining_entry_fees = Decimal(str(pos.get('remaining_entry_fees', 0)))
            allocated_entry_fees = remaining_entry_fees * Decimal(str(close_size)) / Decimal(str(pos['size']))
            if self.portfolio_risk is not None:
                self.portfolio_risk.record_realized_pnl(
                    float(pnl - allocated_entry_fees - Decimal(str(exit_fee))),
                    equity_pnl=float(pnl),
                )

            # Update position (ATOMIC)
            if 'remaining_entry_fees' in pos:
                pos['remaining_entry_fees'] = str(remaining_entry_fees - allocated_entry_fees)
            pos['size'] = contract_sum(pos['size'], -close_size)
            if pos.get('urgent_exit'):
                state = dict(pos['urgent_exit'])
                state['remaining'] = max(0, contract_sum(state['remaining'], -close_size))
                pos['urgent_exit'] = state if state['remaining'] > 0 else None
            basis.cost_cents -= entry_cost_cents
            basis.realized_pnl += pnl
            pos['realized_pnl'] = float(basis.realized_pnl)
            if pos['size'] > 0:
                pos['entry_price'] = float(basis.cost_cents / Decimal(str(pos['size'])))
                self._consume_lots_unlocked(pos, close_size)
            
            # Remove if fully closed
            if pos['size'] <= 0:
                del self.positions[position_key]
                del self._position_accounting[position_key]
                # Clean up lock (optional - prevents memory leak)
                if position_key in self._position_locks:
                    del self._position_locks[position_key]
            
            logger.info(f"Position closed: {ticker} {close_size} contracts, P&L: ${pnl:.2f}")
            
            return float(pnl)
    
    async def deduct_fees_from_daily_pnl(self, fees: float, *, ticker: Optional[str] = None):
        """
        Deduct fees from daily P&L to get net P&L.
        
        This should be called by the executor when fees are incurred to ensure
        daily_pnl reflects net P&L after fees, not gross P&L.
        
        Args:
            fees: Fee amount in dollars to deduct
            ticker: Venue attribution for the cash debit, when known.
        """
        async with self._global_lock:
            self._rollover_daily_pnl_if_needed()
            self._daily_pnl -= Decimal(str(fees))
            self._daily_fees += Decimal(str(fees))
            if ticker is not None:
                self._record_venue_cash_flow_unlocked(ticker, -Decimal(str(fees)))
            if self.portfolio_risk is not None and fees > 0:
                self.portfolio_risk.record_fill(0.0, fees)
            logger.debug(f"Deducted ${fees:.2f} fees from daily P&L, new daily P&L: ${self.daily_pnl:.2f}")
    
    @staticmethod
    def _parse_entry_time(value: Any) -> Optional[datetime]:
        """Parse a stored entry time as a UTC datetime; None without a timezone."""
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value.replace('Z', '+00:00'))
            except ValueError:
                return None
        if not isinstance(value, datetime) or value.tzinfo is None:
            return None
        return value.astimezone(timezone.utc)

    @classmethod
    def _restore_lots(
        cls, lots: Any, size: int, entry_time: datetime,
    ) -> List[Dict[str, Any]]:
        """Rebuild entry lots, falling back to one lot when they are unusable."""
        restored = []
        for lot in lots if isinstance(lots, list) else []:
            lot_time = cls._parse_entry_time(lot.get('entry_time')) if isinstance(lot, dict) else None
            try:
                lot_size = quantity(lot.get('size', 0))
            except (AttributeError, TypeError, ValueError):
                lot_size = 0
            if lot_time is None or lot_size <= 0:
                return [{'size': size, 'entry_time': entry_time}]
            restored_lot = {'size': lot_size, 'entry_time': lot_time}
            drop = valid_drop_percent(lot.get('pinnodds_drop_pct'))
            if drop is not None:
                restored_lot['pinnodds_drop_pct'] = drop
            restored.append(restored_lot)
        if contract_sum(*(lot['size'] for lot in restored)) != size:
            return [{'size': size, 'entry_time': entry_time}]
        return restored

    @staticmethod
    def _consume_lots_unlocked(pos: Dict[str, Any], close_size: int) -> None:
        """Remove closed contracts from the oldest lots first."""
        lots = pos.get('lots')
        if not lots:
            return
        remaining = close_size
        while remaining > 0 and lots:
            taken = min(remaining, lots[0]['size'])
            lots[0]['size'] = contract_sum(lots[0]['size'], -taken)
            remaining = contract_sum(remaining, -taken)
            if lots[0]['size'] <= 0:
                lots.pop(0)
        if lots:
            pos['entry_time'] = lots[0]['entry_time']

    def _position_snapshot_unlocked(self, key: str, include_cost_basis: bool) -> Dict:
        snapshot = self.positions[key].copy()
        if 'lots' in snapshot:
            snapshot['lots'] = [lot.copy() for lot in snapshot['lots']]
        if include_cost_basis:
            basis = self._position_accounting[key]
            # Opt-in decimal strings allow lossless database round trips
            # without leaking Decimal objects.
            snapshot['total_cost_cents'] = str(basis.cost_cents)
            snapshot['realized_pnl_exact'] = str(basis.realized_pnl)
        return snapshot

    async def get_position(
        self, ticker: str, side: Optional[str] = None, *, include_cost_basis: bool = False
    ) -> Optional[Dict]:
        """Read a position; opt into lossless cost fields for persistence."""
        async with self._global_lock:
            if side:
                key = self._position_key(ticker, side)
                if key not in self.positions:
                    return None
                return self._position_snapshot_unlocked(key, include_cost_basis)

            matches = [
                key for key, position in self.positions.items()
                if position.get('ticker') == ticker
            ]
            if len(matches) == 1:
                return self._position_snapshot_unlocked(matches[0], include_cost_basis)
            return None
    
    async def get_all_positions(self, *, include_cost_basis: bool = False) -> List[Dict]:
        """Get snapshots, optionally with lossless JSON-safe cost fields."""
        async with self._global_lock:
            return [
                self._position_snapshot_unlocked(key, include_cost_basis)
                for key in self.positions
            ]

    async def export_reservation(self, client_order_id: str) -> Dict[str, Any]:
        """Snapshot only the reservation being admitted, under the state lock."""
        async with self._global_lock:
            return copy.deepcopy(self.pending_orders[client_order_id])

    async def export_durable_state(self) -> Dict[str, Any]:
        """Return a lossless, JSON-safe snapshot for an atomic ledger commit."""
        async with self._global_lock:
            self._rollover_daily_pnl_if_needed()

            def encode(value: Any) -> Any:
                if isinstance(value, datetime):
                    return value.isoformat()
                if isinstance(value, Decimal):
                    return str(value)
                if isinstance(value, dict):
                    return {key: encode(item) for key, item in value.items()}
                if isinstance(value, list):
                    return [encode(item) for item in value]
                return value

            return {
                'positions': [
                    encode(self._position_snapshot_unlocked(key, include_cost_basis=True))
                    for key in self.positions
                ],
                'reservations': [encode(order.copy()) for order in self.pending_orders.values()],
                'daily': {
                    'utc_day': self._daily_pnl_day,
                    'daily_pnl': str(self._daily_pnl),
                    'fees': str(self._daily_fees),
                    'daily_trades': self.daily_trades,
                },
                'trades': encode(list(self.trades)),
                'portfolio_risk': (
                    encode(self.portfolio_risk.export_state())
                    if self.portfolio_risk is not None else None
                ),
            }

    async def restore_durable_state(self, state: Dict[str, Any]) -> None:
        """Warm in-memory caches from the authoritative transactional ledger."""
        await self.replace_positions(state.get('positions', []))
        await self.replace_pending_orders(state.get('reservations', []))
        async with self._global_lock:
            daily = state.get('daily')
            if daily and daily.get('utc_day') == self._utc_day():
                self._daily_pnl_day = daily['utc_day']
                self._daily_pnl = Decimal(str(daily.get('daily_pnl', 0)))
                self._daily_fees = Decimal(str(daily.get('fees', 0)))
                self.daily_trades = int(daily.get('daily_trades', 0))
            if self.portfolio_risk is not None:
                self.portfolio_risk.restore_state(state.get('portfolio_risk'))
            self.trades = list(state.get('trades', self.trades))

    async def checkpoint_fill_effects(
        self,
        *,
        position_keys: List[str],
        client_order_ids: List[str],
    ) -> Dict[str, Any]:
        """Capture only the state a single fill can change, for rollback.

        A fill changes its own position, its own order's reservation, daily
        accounting, the trade log, and portfolio budgets. Other reservations
        are created and released concurrently by order admission and cleanup
        while the fill awaits its database commit, so they are deliberately
        not captured and a rollback leaves them as they are.
        """
        async with self._global_lock:
            return {
                'positions': {
                    key: (
                        copy.deepcopy(self.positions[key]),
                        copy.deepcopy(self._position_accounting[key]),
                    ) if key in self.positions else None
                    for key in position_keys
                },
                'reservations': {
                    client_order_id: copy.deepcopy(self.pending_orders.get(client_order_id))
                    for client_order_id in client_order_ids
                },
                'venue_cash_flow': dict(self._venue_cash_flow),
                'daily': (
                    self._daily_pnl_day, self._daily_pnl,
                    self._daily_fees, self.daily_trades,
                ),
                'trades': list(self.trades),
                'portfolio_risk': (
                    copy.deepcopy(self.portfolio_risk.export_state())
                    if self.portfolio_risk is not None else None
                ),
            }

    async def rollback_fill_effects(self, checkpoint: Dict[str, Any]) -> None:
        """Atomically undo a fill's effects captured by checkpoint_fill_effects."""
        async with self._global_lock:
            for key, saved in checkpoint['positions'].items():
                if saved is None:
                    self.positions.pop(key, None)
                    self._position_accounting.pop(key, None)
                else:
                    position, accounting = saved
                    self.positions[key] = copy.deepcopy(position)
                    self._position_accounting[key] = copy.deepcopy(accounting)
            for client_order_id, order in checkpoint['reservations'].items():
                if order is None:
                    self.pending_orders.pop(client_order_id, None)
                else:
                    self.pending_orders[client_order_id] = copy.deepcopy(order)
            (
                self._daily_pnl_day, self._daily_pnl,
                self._daily_fees, self.daily_trades,
            ) = checkpoint['daily']
            self._venue_cash_flow = dict(checkpoint['venue_cash_flow'])
            self.trades = list(checkpoint['trades'])
            if self.portfolio_risk is not None:
                self.portfolio_risk.restore_state(checkpoint['portfolio_risk'])

    async def replace_positions(self, positions: List[Dict[str, Any]]) -> None:
        """
        Replace local open positions with an exchange-derived snapshot.

        Used during restart reconciliation. Pending orders are cleared because
        they must be rebuilt from live order state/fills, not stale memory.
        Durable snapshots must include exact ``total_cost_cents``.
        """
        async with self._global_lock:
            replacements = {}
            accounting = {}

            for position in positions:
                ticker = position.get('ticker')
                size = quantity(position.get('size') or 0)
                if not ticker or size <= 0:
                    continue

                side = position.get('side', 'yes')
                position_key = self._position_key(ticker, side)
                previous = self.positions.get(position_key) or {}
                if position.get('total_cost_cents') is None:
                    raise ValueError(f"Missing exact total_cost_cents for {ticker} {side}")
                cost_cents = Decimal(str(position['total_cost_cents']))
                realized_pnl = Decimal(str(
                    position.get('realized_pnl_exact', position.get('realized_pnl')) or 0
                ))
                if not cost_cents.is_finite() or cost_cents < 0 or not realized_pnl.is_finite():
                    raise ValueError(f"Invalid position cost/P&L for {ticker} {side}")
                accounting[position_key] = _PositionAccounting(cost_cents, realized_pnl)
                entry_time = (
                    self._parse_entry_time(position.get('entry_time'))
                    or datetime.now(timezone.utc)
                )
                lots = position.get('lots')
                if lots is None and size == previous.get('size') and (
                    not position.get('position_id') or position['position_id'] == previous.get('position_id')
                ):
                    # Exchange position snapshots omit entry lots. They can
                    # corroborate the quantity of the already reconciled lots.
                    lots = previous.get('lots')
                    entry_time = previous.get('entry_time') or entry_time
                replacements[position_key] = {
                    'ticker': ticker,
                    'side': side,
                    'size': size,
                    # Recovered dollar exposure can imply fractional-cent cost.
                    'entry_price': float(cost_cents / Decimal(str(size))),
                    'entry_edge': float(position.get('entry_edge') or 0.0),
                    'entry_time': entry_time,
                    'lots': self._restore_lots(lots, size, entry_time),
                    'realized_pnl': float(realized_pnl),
                    'pinnacle_target_price': position.get('pinnacle_target_price'),
                    'client_order_id': position.get('client_order_id'),
                    'risk_context': dict(position.get('risk_context') or {}),
                }
                if 'remaining_entry_fees' in position:
                    replacements[position_key]['remaining_entry_fees'] = str(position['remaining_entry_fees'])
                # Exchange snapshots carry no exit state: keep what this
                # process saved for the same position, so a restart or
                # reconciliation does not change its stop or target.
                for field in ('pinnacle_target_price', 'position_id', 'lifetime_entry_quantity',
                              'entry_fees_known', *EXIT_STATE_FIELDS):
                    if field == 'urgent_exit' and field in position:
                        replacements[position_key][field] = copy.deepcopy(position[field])
                        continue
                    value = position.get(field)
                    if value is None:
                        value = previous.get(field)
                    if value is not None:
                        replacements[position_key][field] = value

            self.positions = replacements
            self._position_accounting = accounting
            self.pending_orders.clear()
            self._position_locks = {
                position_key: asyncio.Lock()
                for position_key in self.positions
            }

    async def replace_pending_orders(self, orders: List[Dict[str, Any]]) -> None:
        """
        Replace pending reservations with exchange-derived open orders.

        This is used only during restart reconciliation. Unlike
        reserve_pending_order, it does not resize or reject orders because these
        orders already exist on the exchange and must be reflected locally.
        """
        async with self._global_lock:
            self.pending_orders = {}

            for order in orders:
                client_order_id = order.get('client_order_id')
                ticker = order.get('ticker')
                size = quantity(order.get('quantity') or order.get('size') or 0)
                price = float(order.get('price') or 0)
                action = order.get('action')

                if not client_order_id or not ticker or size <= 0 or price <= 0:
                    continue
                index = order.get('exchange_index')
                if index is None:
                    index = (order.get('execution_context') or order.get('risk_context') or {}).get('exchange_index')
                if index is not None:
                    self.register_market_shard(ticker, index)

                created_at = order.get('created_at') or order.get('entry_time')
                if isinstance(created_at, str):
                    try:
                        created_at = datetime.fromisoformat(created_at.replace('Z', '+00:00'))
                    except ValueError:
                        created_at = None
                self.pending_orders[client_order_id] = {
                    'client_order_id': client_order_id,
                    'ticker': ticker,
                    'side': order.get('side', 'yes'),
                    'action': action,
                    'size': size,
                    'price': price,
                    'edge': float(order.get('edge') or 0.0),
                    'exchange_index': index,
                    'exposure': (
                        self._exposure(size, price)
                        if action == "buy"
                        else 0.0
                    ),
                    'correlation_key': self._correlation_key(ticker),
                    'risk_context': dict(
                        order.get('risk_context') or order.get('execution_context') or {}
                    ),
                    'created_at': created_at or datetime.now(),
                    'reconciled_from_exchange': True,
                }
    
    async def record_trade(
        self,
        ticker: str,
        side: str,
        action: str,
        size: int,
        price: int,
        edge: float,
        order_id: Optional[str] = None
    ):
        """Record a trade for analysis (thread-safe)."""
        async with self._global_lock:
            self._rollover_daily_pnl_if_needed()
            trade = {
                'timestamp': datetime.now(),
                'ticker': ticker,
                'side': side,
                'action': action,
                'size': size,
                'price': price,
                'edge': edge,
                'order_id': order_id
            }
            
            self.trades.append(trade)
            self.daily_trades += 1
            if self.portfolio_risk is not None:
                self.portfolio_risk.record_fill(self._exposure(size, price))

    async def get_portfolio_risk_snapshot(self) -> Dict[str, Any]:
        """Return an atomic multidimensional portfolio-risk snapshot."""
        async with self._global_lock:
            if self.portfolio_risk is None:
                return {}
            return self.portfolio_risk.snapshot(
                self.positions.values(), self.pending_orders.values()
            )

    async def mark_market_risk_state(
        self,
        ticker: str,
        *,
        settlement_pending: Optional[bool] = None,
        unresolved: Optional[bool] = None,
    ) -> None:
        """Update lifecycle risk flags on every held or reserved side of a market.

        Exchange lifecycle/reconciliation code can call this when a market closes,
        enters settlement, or remains unresolved. The next durable-state sync writes
        the flags with positions and reservations.
        """
        updates = {
            name: value
            for name, value in {
                "settlement_pending": settlement_pending,
                "unresolved": unresolved,
            }.items()
            if value is not None
        }
        async with self._global_lock:
            for item in (*self.positions.values(), *self.pending_orders.values()):
                if item.get("ticker") == ticker:
                    item.setdefault("risk_context", {}).update(updates)
    
    async def get_statistics(self) -> Dict:
        """Get trading statistics (thread-safe)."""
        async with self._global_lock:
            if not self.trades:
                return {
                    'total_trades': 0,
                    'total_pnl': 0.0,
                    'win_rate': 0.0,
                    'avg_edge': 0.0,
                    'open_positions': len(self.positions),
                    'pending_orders': len(self.pending_orders),
                    'pending_exposure': self._pending_buy_exposure_unlocked(),
                    'total_exposure': self._total_exposure_unlocked(include_pending=True)
                }
            
            total_trades = len(self.trades)
            total_pnl = self.daily_pnl
            
            # Calculate win rate (simplified)
            winning_trades = sum(1 for t in self.trades if t.get('edge', 0) > 0)
            win_rate = winning_trades / total_trades if total_trades > 0 else 0
            
            # Average edge
            avg_edge = sum(t.get('edge', 0) for t in self.trades) / total_trades
            
            return {
                'total_trades': total_trades,
                'total_pnl': total_pnl,
                'win_rate': win_rate,
                'avg_edge': avg_edge,
                'open_positions': len(self.positions),
                'pending_orders': len(self.pending_orders),
                'pending_exposure': self._pending_buy_exposure_unlocked(),
                'total_exposure': self._total_exposure_unlocked(include_pending=True)
            }
