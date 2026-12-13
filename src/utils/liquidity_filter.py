"""
Liquidity filtering to avoid slippage and ensure profitable trades.

This module checks market liquidity before placing orders to ensure:
1. Sufficient daily volume (avoid thin markets)
2. Adequate orderbook depth (avoid slippage)
3. Reasonable bid-ask spread (avoid excessive costs)
4. Profitability after fees (ensure positive expected value)
"""

from decimal import ROUND_CEILING, Decimal
from typing import Dict, Any, Optional, Tuple
from dataclasses import dataclass

from .fee_schedule import FeeLookup, MarketFee, fee_coefficient, lookup_market_fee
from .fixed_point import spread_in_cents
from .logger import get_logger

logger = get_logger(__name__)


@dataclass
class LiquidityMetrics:
    """Liquidity metrics for a market."""
    daily_volume: float  # Contracts traded in the last 24 hours
    orderbook_depth: int  # Contracts at best price
    spread_levels: int  # Number of price levels
    bid_ask_spread: float  # Spread in cents
    best_bid: Optional[int]  # Best bid price in cents
    best_ask: Optional[int]  # Best ask price in cents
    is_liquid: bool  # Whether market passes liquidity filters
    rejection_reason: Optional[str]  # Reason for rejection if not liquid


class LiquidityFilter:
    """
    Filter markets based on liquidity to avoid slippage.
    
    Checks:
    1. Minimum 24h volume in contracts (e.g., 10,000)
    2. Minimum orderbook depth (e.g., 50 contracts)
    3. Minimum spread levels (e.g., 3 price levels)
    4. Maximum bid-ask spread (e.g., 5 cents)
    """
    
    def __init__(
        self,
        min_daily_volume: float = 9_000,
        min_orderbook_depth: int = 50,
        min_spread_levels: int = 3,
        max_bid_ask_spread: float = 0.05
    ):
        """
        Initialize liquidity filter.
        
        Args:
            min_daily_volume: Minimum contracts traded in the last 24 hours
            min_orderbook_depth: Minimum contracts at best price
            min_spread_levels: Minimum number of price levels
            max_bid_ask_spread: Maximum bid-ask spread in dollars
        """
        self.min_daily_volume = min_daily_volume
        self.min_orderbook_depth = min_orderbook_depth
        self.min_spread_levels = min_spread_levels
        self.max_bid_ask_spread = max_bid_ask_spread
        
        logger.info(
            f"Initialized liquidity filter: "
            f"min_volume={min_daily_volume:,.0f} contracts, "
            f"min_depth={min_orderbook_depth}, "
            f"min_levels={min_spread_levels}, "
            f"max_spread=${max_bid_ask_spread:.2f}"
        )
    
    def check_liquidity(
        self,
        market: Dict[str, Any],
        orderbook: Dict[str, Any],
        side: str = "yes"
    ) -> LiquidityMetrics:
        """
        Check if market has sufficient liquidity.
        
        Args:
            market: Market data from Kalshi
            orderbook: Orderbook data from Kalshi
            side: Contract side to validate ("yes" or "no")
            
        Returns:
            LiquidityMetrics with liquidity assessment
        """
        ticker = market.get('ticker', 'UNKNOWN')
        
        # Extract market metrics
        daily_volume = market.get('volume_24h', 0) or 0
        
        # Extract metrics for the traded contract only. YES and NO prices live
        # in separate contract price spaces and must not be mixed.
        side_levels = orderbook.get(side, [])
        
        # Calculate best bid/ask
        best_bid, best_ask = self._get_best_prices(side_levels)
        
        # Calculate orderbook depth (contracts at best price)
        orderbook_depth = self._calculate_depth(side_levels)
        
        # Count spread levels
        spread_levels = len(side_levels)
        
        # Calculate bid-ask spread
        bid_ask_spread = self._calculate_spread(best_bid, best_ask)
        
        # Check each filter
        is_liquid = True
        rejection_reason = None
        
        # 1. Check daily volume
        if daily_volume < self.min_daily_volume:
            is_liquid = False
            rejection_reason = (
                f"Low volume: {daily_volume:,.0f} < {self.min_daily_volume:,.0f} contracts in 24h"
            )
            logger.debug(f"{ticker}: {rejection_reason}")
        
        # 2. Check orderbook depth
        elif orderbook_depth < self.min_orderbook_depth:
            is_liquid = False
            rejection_reason = f"Thin orderbook: {orderbook_depth} contracts < {self.min_orderbook_depth}"
            logger.debug(f"{ticker}: {rejection_reason}")
        
        # 3. Check spread levels
        elif spread_levels < self.min_spread_levels:
            is_liquid = False
            rejection_reason = f"Few price levels: {spread_levels} < {self.min_spread_levels}"
            logger.debug(f"{ticker}: {rejection_reason}")
        
        # 4. Check bid-ask spread
        elif bid_ask_spread > self.max_bid_ask_spread:
            is_liquid = False
            rejection_reason = f"Wide spread: ${bid_ask_spread:.2f} > ${self.max_bid_ask_spread:.2f}"
            logger.debug(f"{ticker}: {rejection_reason}")
        
        if is_liquid:
            logger.info(
                f"{ticker}: ✓ Liquid market - "
                f"volume={daily_volume:,.0f} contracts, "
                f"depth={orderbook_depth}, "
                f"levels={spread_levels}, "
                f"spread=${bid_ask_spread:.2f}"
            )
        
        return LiquidityMetrics(
            daily_volume=daily_volume,
            orderbook_depth=orderbook_depth,
            spread_levels=spread_levels,
            bid_ask_spread=bid_ask_spread,
            best_bid=best_bid,
            best_ask=best_ask,
            is_liquid=is_liquid,
            rejection_reason=rejection_reason
        )
    
    def _get_best_prices(
        self,
        levels: list
    ) -> Tuple[Optional[int], Optional[int]]:
        """
        Get best bid and ask prices from orderbook.
        
        Args:
            levels: Orderbook levels for a single traded side
            
        Returns:
            Tuple of (best_bid, best_ask) in cents
        """
        best_bid = None
        best_ask = None
        
        # Extract bids and asks from this side only.
        all_bids = []
        all_asks = []
        
        for level in levels:
            price = level.get('price')
            level_type = level.get('type', '').lower()
            
            if price is not None:
                if level_type == 'bid':
                    all_bids.append(price)
                elif level_type == 'ask':
                    all_asks.append(price)
        
        # Best bid is highest bid price
        if all_bids:
            best_bid = max(all_bids)
        
        # Best ask is lowest ask price
        if all_asks:
            best_ask = min(all_asks)
        
        return best_bid, best_ask
    
    def _calculate_depth(
        self,
        levels: list
    ) -> int:
        """
        Calculate orderbook depth (contracts at best price).
        
        Args:
            levels: Orderbook levels for a single traded side
            
        Returns:
            Total contracts at best bid/ask
        """
        depth = 0
        
        # Get best prices
        best_bid, best_ask = self._get_best_prices(levels)
        
        # Sum contracts at best prices
        for level in levels:
            price = level.get('price')
            size = level.get('size', 0)
            
            if price == best_bid or price == best_ask:
                depth += size
        
        return depth
    
    def _calculate_spread(
        self,
        best_bid: Optional[int],
        best_ask: Optional[int]
    ) -> float:
        """
        Calculate bid-ask spread.
        
        Args:
            best_bid: Best bid price in cents
            best_ask: Best ask price in cents
            
        Returns:
            Spread in dollars
        """
        if best_bid is None or best_ask is None:
            return float('inf')  # No spread available
        
        # Spread in cents
        spread_cents = spread_in_cents(best_bid, best_ask)
        
        # Convert to dollars
        spread_dollars = spread_cents / 100.0
        
        return spread_dollars


def kalshi_order_fee(
    price: float,
    size: int,
    coefficient: float,
    *,
    fee_free_min_price: float = 0,
    fee_free_max_price: float = 100,
    min_fee: float = 0.0,
    max_fee: Optional[float] = None,
    precision: float = 0.01,
) -> float:
    """
    Kalshi's fee for one order: coefficient × C × P × (1 − P), rounded up.

    Per Kalshi's fee-rounding rules the fee accrues per fill, but rounding
    overpayment is tracked across the whole order and rebated, so the order
    as a whole pays the model fee rounded up to the account's balance
    precision: $0.01 for most accounts, $0.0001 for direct members. 100
    contracts at 50¢ therefore cost $1.75 rather than 100 × $0.02. The
    arithmetic is done in Decimal because binary floats land just above exact
    cent values (0.07 × 100 × 0.25 = 1.7500000000000002), which a ceiling
    turns into an extra cent.

    Args:
        price: Contract price in cents
        size: Number of contracts
        coefficient: 0.07 for taker orders, the maker coefficient otherwise
        fee_free_min_price: Prices below this are fee-free
        fee_free_max_price: Prices above this are fee-free
        min_fee: Minimum fee per contract in dollars
        max_fee: Maximum fee per contract in dollars, if capped
        precision: Balance precision the order's fee is rounded up to

    Returns:
        Fee in dollars
    """
    if size <= 0 or price < fee_free_min_price or price > fee_free_max_price:
        return 0.0
    probability = Decimal(str(price)) / 100
    raw = Decimal(str(coefficient)) * Decimal(str(size)) * probability * (1 - probability)
    fee = raw.quantize(Decimal(str(precision)), rounding=ROUND_CEILING)
    if max_fee is not None:
        fee = min(fee, Decimal(str(max_fee)) * Decimal(str(size)))
    fee = max(fee, Decimal(str(min_fee)) * Decimal(str(size)))
    return float(fee)


class FeeCalculator:
    """
    Calculate Kalshi trading fees using the parabolic formula.

    Kalshi fee per order: ceil(coefficient × C × P × (1 − P)), where P is the
    contract price in dollars and C the number of contracts. When a market's
    fee structure is known (``fee_lookup``), the coefficient follows its
    series or event fee type and multiplier; otherwise takers pay the
    configured 0.07 and makers the configured maker coefficient.

    The bot buys and later sells every position, so the estimates here are
    round trips: an entry order at the entry price plus an exit order at the
    expected exit price (the entry price when none is given).
    """

    def __init__(
        self,
        fee_coefficient: float = 0.07,
        min_fee: float = 0.00,
        max_fee: float = 0.02,
        fee_free_min_price: int = 0,
        fee_free_max_price: int = 100,
        min_profit_after_fees: float = 0.01,
        maker_fee_coefficient: Optional[float] = None,
        fee_precision: float = 0.01,
        fee_lookup: Optional[FeeLookup] = None,
    ):
        """
        Initialize fee calculator with parabolic formula.

        Args:
            fee_coefficient: Taker fee coefficient (0.07 for Kalshi)
            min_fee: Minimum fee per contract in dollars
            max_fee: Maximum fee per contract in dollars
            fee_free_min_price: Price below which no fees apply (disabled by default)
            fee_free_max_price: Price above which no fees apply (disabled by default)
            min_profit_after_fees: Minimum profit per contract after fees
            maker_fee_coefficient: Maker fee coefficient; a quarter of the
                taker coefficient when not given
            fee_precision: Balance precision each order's fee is rounded up
                to ($0.01, or $0.0001 for direct members)
            fee_lookup: Returns a market's fee structure by ticker, or None
                when it is unknown
        """
        self.fee_coefficient = fee_coefficient
        self.maker_fee_coefficient = (
            fee_coefficient / 4.0 if maker_fee_coefficient is None else maker_fee_coefficient
        )
        self.min_fee = min_fee
        self.max_fee = max_fee
        self.fee_free_min_price = fee_free_min_price
        self.fee_free_max_price = fee_free_max_price
        self.min_profit_after_fees = min_profit_after_fees
        self.fee_precision = fee_precision
        self.fee_lookup = fee_lookup

        logger.info(
            f"Initialized fee calculator with parabolic formula: "
            f"{fee_coefficient} × C × P × (1-P) per order "
            f"(maker {self.maker_fee_coefficient}), "
            f"max=${max_fee:.4f}/contract, "
            f"fee-free: <{fee_free_min_price}¢ or >{fee_free_max_price}¢, "
            f"min_profit=${min_profit_after_fees:.2f}"
        )

    def market_fee(self, ticker: Optional[str]) -> Optional[MarketFee]:
        """The market's fee structure, or None when it is unknown."""
        return lookup_market_fee(self.fee_lookup, ticker)

    def _fee_params(self, ticker: Optional[str], is_maker: bool) -> Tuple[float, Optional[float]]:
        """Coefficient and per-contract cap for one order in a market.

        KALSHI_MAX_FEE is not part of Kalshi's schedule; it only bounds the
        global estimate. A market with a known fee structure is charged its
        own rate uncapped, so a multiplier above 1 is never understated.
        """
        market_fee = self.market_fee(ticker)
        coefficient = fee_coefficient(
            market_fee,
            is_maker=is_maker,
            base_taker_coefficient=self.fee_coefficient,
            default_maker_coefficient=self.maker_fee_coefficient,
        )
        known = market_fee is not None and market_fee.priceable
        return coefficient, (None if known else self.max_fee)

    def order_fee(
        self, size: int, price: float, is_maker: bool = False, ticker: Optional[str] = None,
    ) -> float:
        """Fee for a single order of ``size`` contracts at ``price`` cents."""
        coefficient, max_fee = self._fee_params(ticker, is_maker)
        return kalshi_order_fee(
            price, size, coefficient,
            fee_free_min_price=self.fee_free_min_price,
            fee_free_max_price=self.fee_free_max_price,
            min_fee=self.min_fee,
            max_fee=max_fee,
            precision=self.fee_precision,
        )

    def marginal_fee_per_contract(
        self,
        price: float,
        exit_price: Optional[float] = None,
        is_maker: bool = False,
        ticker: Optional[str] = None,
    ) -> float:
        """Round-trip fee per contract before per-order rounding.

        This is what each contract costs in a large order, where rounding the
        order total up to the balance precision adds almost nothing. Used to
        screen edges before the order size is known; the sized order is then
        checked with its rounded fees.
        """
        raw_coefficient, max_fee = self._fee_params(ticker, is_maker)
        coefficient = Decimal(str(raw_coefficient))

        def one_way(at: float) -> Decimal:
            if at < self.fee_free_min_price or at > self.fee_free_max_price:
                return Decimal("0")
            probability = Decimal(str(at)) / 100
            fee = coefficient * probability * (1 - probability)
            if max_fee is not None:
                fee = min(fee, Decimal(str(max_fee)))
            return max(fee, Decimal(str(self.min_fee)))

        exit_at = price if exit_price is None else exit_price
        return float(one_way(price) + one_way(exit_at))

    def calculate_fees(
        self,
        size: int,
        price: int,
        side: str = "yes",
        is_maker: bool = False,
        exit_price: Optional[float] = None,
        ticker: Optional[str] = None,
    ) -> float:
        """
        Round-trip fees for a position: entry order plus exit order.

        Args:
            size: Number of contracts
            price: Entry price in cents
            side: "yes" or "no"
            is_maker: True if maker order (limit), False if taker (market)
            exit_price: Expected exit price in cents; defaults to ``price``
            ticker: Market ticker, to apply its own fee structure

        Returns:
            Total round-trip fees in dollars
        """
        exit_at = price if exit_price is None else exit_price
        total_fees = (
            self.order_fee(size, price, is_maker, ticker=ticker)
            + self.order_fee(size, exit_at, is_maker, ticker=ticker)
        )

        fee_type = "maker" if is_maker else "taker"
        logger.debug(
            f"Fee calculation ({fee_type} round-trip): {size} contracts @ {price}¢ "
            f"-> {exit_at}¢ ({side}) = ${total_fees:.2f} total"
        )

        return total_fees

    def calculate_one_way_fees(
        self,
        size: int,
        price: int,
        side: str = "yes",
        is_maker: bool = False,
        ticker: Optional[str] = None,
    ) -> float:
        """Calculate one-way exit fees for an open position."""
        return self.order_fee(size, price, is_maker, ticker=ticker)

    def estimate_unrealized_pnl(
        self,
        entry_price: int,
        mark_price: int,
        size: int,
        side: str = "yes",
        is_maker: bool = False,
        ticker: Optional[str] = None,
    ) -> float:
        """
        Estimate net unrealized P&L if the position were closed at mark_price.

        Entry fees are excluded because realized daily P&L already deducts them
        when fills are recorded.
        """
        gross_pnl = (mark_price - entry_price) * size / 100.0
        exit_fees = self.calculate_one_way_fees(
            size,
            mark_price,
            side,
            is_maker=is_maker,
            ticker=ticker,
        )
        return gross_pnl - exit_fees

    def calculate_profit_after_fees(
        self,
        edge: float,
        price: int,
        size: int,
        side: str = "yes",
        exit_price: Optional[float] = None,
        ticker: Optional[str] = None,
        *,
        exit_order: bool = True,
    ) -> float:
        """
        Calculate expected profit after entry and any exit order fees.

        Args:
            edge: Expected value per contract before fees (e.g., 0.03 = 3 cents)
            price: Entry price in cents
            size: Number of contracts
            side: "yes" or "no"
            exit_price: Expected exit price in cents; defaults to ``price``
            ticker: Market ticker, to apply its own fee structure
            exit_order: False when liquidation fails and no exit fee is incurred

        Returns:
            Expected profit after round-trip fees in dollars
        """
        expected_profit_before_fees = edge * size
        fees = (self.calculate_fees(size, price, side, is_maker=False, exit_price=exit_price, ticker=ticker)
                if exit_order else self.order_fee(size, price, ticker=ticker))
        return expected_profit_before_fees - fees

    def is_profitable(
        self,
        edge: float,
        price: int,
        size: int,
        side: str = "yes",
        exit_price: Optional[float] = None,
        ticker: Optional[str] = None,
    ) -> Tuple[bool, float, str]:
        """
        Check if trade is profitable after round-trip fees.

        Args:
            edge: Expected value per contract before fees (e.g., 0.03 = 3 cents)
            price: Entry price in cents
            size: Number of contracts
            side: "yes" or "no"
            exit_price: Expected exit price in cents; defaults to ``price``
            ticker: Market ticker, to apply its own fee structure

        Returns:
            Tuple of (is_profitable, profit_per_contract, reason)
        """
        total_profit = self.calculate_profit_after_fees(
            edge, price, size, side, exit_price, ticker=ticker,
        )
        profit_per_contract = total_profit / size if size > 0 else 0

        # Check if price is in fee-free range
        effective_price = price
        is_fee_free = (effective_price < self.fee_free_min_price or
                      effective_price > self.fee_free_max_price)

        # Check if profitable
        is_profitable = profit_per_contract >= self.min_profit_after_fees

        if is_fee_free:
            reason = f"Fee-free & profitable: ${profit_per_contract:.3f}/contract (price {effective_price}¢)"
        elif is_profitable:
            reason = f"Profitable (round-trip): ${profit_per_contract:.3f}/contract after fees"
        else:
            reason = f"Unprofitable (round-trip): ${profit_per_contract:.3f}/contract < ${self.min_profit_after_fees:.3f}"

        return is_profitable, profit_per_contract, reason

    def adjust_edge_for_fees(
        self,
        edge: float,
        price: int,
        size: Optional[int],
        side: str = "yes",
        exit_price: Optional[float] = None,
        ticker: Optional[str] = None,
    ) -> float:
        """
        Adjust edge to account for round-trip fees.

        Args:
            edge: Expected value per contract before fees
            price: Entry price in cents
            size: Number of contracts; fees are rounded per order, so the
                per-contract fee is highest for a single contract. None uses
                the unrounded per-contract fee, for when the size is unknown.
            side: "yes" or "no"
            exit_price: Expected exit price in cents; defaults to ``price``
            ticker: Market ticker, to apply its own fee structure

        Returns:
            Net expected value per contract after round-trip fees
        """
        if size is None:
            fee_per_contract = self.marginal_fee_per_contract(price, exit_price, ticker=ticker)
        elif size <= 0:
            return 0
        else:
            fees = self.calculate_fees(
                size, price, side, is_maker=False, exit_price=exit_price, ticker=ticker,
            )
            fee_per_contract = fees / size
        # Strip binary-float noise so an edge exactly at the minimum passes.
        # This precision is far finer than Kalshi's smallest price or fee tick.
        return round(edge - fee_per_contract, 12)


def check_market_liquidity_and_fees(
    market: Dict[str, Any],
    orderbook: Dict[str, Any],
    edge: float,
    price: int,
    size: int,
    side: str,
    liquidity_filter: LiquidityFilter,
    fee_calculator: FeeCalculator,
    exit_price: Optional[float] = None,
) -> Tuple[bool, str]:
    """
    Check if market passes liquidity filters and is profitable after fees.

    Args:
        market: Market data
        orderbook: Orderbook data
        edge: Expected value per contract before fees
        price: Entry price in cents
        size: Number of contracts
        side: "yes" or "no"
        liquidity_filter: Liquidity filter instance
        fee_calculator: Fee calculator instance
        exit_price: Expected exit price in cents; defaults to ``price``

    Returns:
        Tuple of (should_trade, reason)
    """
    ticker = market.get('ticker', 'UNKNOWN')

    # 1. Check liquidity
    liquidity = liquidity_filter.check_liquidity(market, orderbook, side=side)

    if not liquidity.is_liquid:
        return False, f"Liquidity check failed: {liquidity.rejection_reason}"

    # 2. Check profitability after fees
    is_profitable, profit_per_contract, reason = fee_calculator.is_profitable(
        edge, price, size, side, exit_price=exit_price, ticker=market.get('ticker'),
    )
    
    if not is_profitable:
        return False, f"Fee check failed: {reason}"
    
    # All checks passed
    logger.info(
        f"{ticker}: ✓ Passed all checks - "
        f"liquid market, ${profit_per_contract:.3f}/contract profit after fees"
    )
    
    return True, f"Liquid and profitable: ${profit_per_contract:.3f}/contract"
