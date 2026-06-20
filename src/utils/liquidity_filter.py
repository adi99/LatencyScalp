"""
Liquidity filtering to avoid slippage and ensure profitable trades.

This module checks market liquidity before placing orders to ensure:
1. Sufficient daily volume (avoid thin markets)
2. Adequate orderbook depth (avoid slippage)
3. Reasonable bid-ask spread (avoid excessive costs)
4. Profitability after fees (ensure positive expected value)
"""

from typing import Dict, Any, Optional, Tuple
from dataclasses import dataclass

from .logger import get_logger

logger = get_logger(__name__)


@dataclass
class LiquidityMetrics:
    """Liquidity metrics for a market."""
    daily_volume: float  # Daily volume in USD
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
    1. Minimum daily volume (e.g., $10,000)
    2. Minimum orderbook depth (e.g., 50 contracts)
    3. Minimum spread levels (e.g., 3 price levels)
    4. Maximum bid-ask spread (e.g., 5 cents)
    """
    
    def __init__(
        self,
        min_daily_volume: float = 10000,
        min_orderbook_depth: int = 50,
        min_spread_levels: int = 3,
        max_bid_ask_spread: float = 0.05
    ):
        """
        Initialize liquidity filter.
        
        Args:
            min_daily_volume: Minimum daily volume in USD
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
            f"min_volume=${min_daily_volume:,.0f}, "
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
            rejection_reason = f"Low volume: ${daily_volume:,.0f} < ${self.min_daily_volume:,.0f}"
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
                f"volume=${daily_volume:,.0f}, "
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
        spread_cents = best_ask - best_bid
        
        # Convert to dollars
        spread_dollars = spread_cents / 100.0
        
        return spread_dollars


class FeeCalculator:
    """
    Calculate Kalshi trading fees using actual parabolic formula.
    
    Kalshi fee formula (2026): 0.07 × P × (1-P)
    where P is the contract price in dollars
    
    - Maximum taker fee: $0.02 (2¢) at 50¢ after rounding up
    - Minimum fee: $0.00 at extreme prices (<2¢ or >98¢)
    - Parabolic structure: highest fees at 50/50 odds, lowest at extremes
    
    Source: https://whirligigbear.substack.com/p/makertaker-math-on-kalshi
    """
    
    def __init__(
        self,
        fee_coefficient: float = 0.07,
        min_fee: float = 0.00,
        max_fee: float = 0.02,
        fee_free_min_price: int = 0,
        fee_free_max_price: int = 100,
        min_profit_after_fees: float = 0.01
    ):
        """
        Initialize fee calculator with parabolic formula.
        
        Args:
            fee_coefficient: Fee coefficient (0.07 for Kalshi)
            min_fee: Minimum fee per contract in dollars
            max_fee: Maximum fee per contract in dollars
            fee_free_min_price: Price below which no fees apply (disabled by default)
            fee_free_max_price: Price above which no fees apply (disabled by default)
            min_profit_after_fees: Minimum profit per contract after fees
        """
        self.fee_coefficient = fee_coefficient
        self.min_fee = min_fee
        self.max_fee = max_fee
        self.fee_free_min_price = fee_free_min_price
        self.fee_free_max_price = fee_free_max_price
        self.min_profit_after_fees = min_profit_after_fees
        
        logger.info(
            f"Initialized fee calculator with parabolic formula: "
            f"{fee_coefficient} × P × (1-P), "
            f"max=${max_fee:.4f}, "
            f"fee-free: <{fee_free_min_price}¢ or >{fee_free_max_price}¢, "
            f"min_profit=${min_profit_after_fees:.2f}"
        )
    
    def calculate_fee_per_contract(
        self,
        price: int,
        side: str = "yes",
        is_maker: bool = False
    ) -> float:
        """
        Calculate round-trip fee per contract using Kalshi's parabolic formula.
        
        Formula (per side):
        - Taker: ceil(0.07 × P × (1-P))
        - Maker: ceil(0.0175 × P × (1-P)) [25% of taker]
        
        CRITICAL: This bot ALWAYS uses round-trip fees!
        Round-trip = Entry fee + Exit fee = 2 × one-way fee
        
        This is a latency arbitrage bot - you always buy and sell quickly.
        
        Args:
            price: Order price in cents
            side: "yes" or "no"
            is_maker: True if maker order (limit), False if taker (market)
            
        Returns:
            Round-trip fee per contract in dollars
        """
        # Fee math uses the traded contract price. Buying NO at 35c costs 35c,
        # not the complementary YES price.
        effective_price = price
        
        # Check if price is in fee-free range
        if effective_price < self.fee_free_min_price or effective_price > self.fee_free_max_price:
            return 0.0
        
        # Convert to dollars
        price_dollars = effective_price / 100.0
        
        # Choose coefficient based on maker/taker
        coefficient = self.fee_coefficient / 4.0 if is_maker else self.fee_coefficient
        
        # Kalshi's parabolic fee formula (one-way)
        one_way_fee = coefficient * price_dollars * (1 - price_dollars)
        
        # Round up to nearest cent (Kalshi uses ceiling function)
        import math
        one_way_fee = math.ceil(one_way_fee * 100) / 100
        
        # Clamp to min/max
        one_way_fee = max(self.min_fee, min(self.max_fee, one_way_fee))
        
        # ALWAYS use round-trip (entry + exit)
        round_trip_fee = one_way_fee * 2
        
        return round_trip_fee
    
    def calculate_fees(
        self,
        size: int,
        price: int,
        side: str = "yes",
        is_maker: bool = False
    ) -> float:
        """
        Calculate total round-trip fees for an order using parabolic formula.
        
        CRITICAL: This bot ALWAYS uses round-trip fees!
        Fees are charged on BOTH buy AND sell.
        
        Args:
            size: Number of contracts
            price: Order price in cents
            side: "yes" or "no"
            is_maker: True if maker order (limit), False if taker (market)
            
        Returns:
            Total round-trip fees in dollars
        """
        fee_per_contract = self.calculate_fee_per_contract(price, side, is_maker)
        total_fees = size * fee_per_contract
        
        fee_type = "maker" if is_maker else "taker"
        logger.debug(
            f"Fee calculation ({fee_type} round-trip): {size} contracts @ {price}¢ ({side}) = "
            f"${fee_per_contract:.4f}/contract × {size} = ${total_fees:.2f} total"
        )
        
        return total_fees
    
    def calculate_one_way_fees(
        self,
        size: int,
        price: int,
        side: str = "yes",
        is_maker: bool = False,
    ) -> float:
        """Calculate one-way exit fees for an open position."""
        return self.calculate_fees(size, price, side, is_maker=is_maker) / 2.0

    def estimate_unrealized_pnl(
        self,
        entry_price: int,
        mark_price: int,
        size: int,
        side: str = "yes",
        is_maker: bool = False,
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
        )
        return gross_pnl - exit_fees

    def calculate_profit_after_fees(
        self,
        edge: float,
        price: int,
        size: int,
        side: str = "yes"
    ) -> float:
        """
        Calculate expected profit after round-trip fees.
        
        CRITICAL: This bot ALWAYS uses round-trip fees!
        
        Args:
            edge: Raw expected value per contract before fees (e.g., 0.03 = 3 cents)
            price: Order price in cents
            size: Number of contracts
            side: "yes" or "no"
            
        Returns:
            Expected profit after round-trip fees in dollars
        """
        # Raw edge is fair probability minus Kalshi price probability, which is
        # the expected dollar value per binary contract before fees.
        expected_profit_before_fees = edge * size
        
        # Calculate round-trip fees
        fees = self.calculate_fees(size, price, side, is_maker=False)
        
        # Profit after fees
        profit_after_fees = expected_profit_before_fees - fees
        
        return profit_after_fees
    
    def is_profitable(
        self,
        edge: float,
        price: int,
        size: int,
        side: str = "yes"
    ) -> Tuple[bool, float, str]:
        """
        Check if trade is profitable after round-trip fees.
        
        CRITICAL: This bot ALWAYS uses round-trip fees!
        
        Args:
            edge: Raw expected value per contract before fees (e.g., 0.03 = 3 cents)
            price: Order price in cents
            size: Number of contracts
            side: "yes" or "no"
            
        Returns:
            Tuple of (is_profitable, profit_per_contract, reason)
        """
        # Calculate profit after round-trip fees
        total_profit = self.calculate_profit_after_fees(edge, price, size, side)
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
        size: int,
        side: str = "yes"
    ) -> float:
        """
        Adjust edge to account for round-trip fees.
        
        CRITICAL: This bot ALWAYS uses round-trip fees!
        
        Args:
            edge: Raw expected value per contract before fees
            price: Order price in cents
            size: Number of contracts
            side: "yes" or "no"
            
        Returns:
            Net expected value per contract after round-trip fees
        """
        # Convert round-trip fees to per-contract edge units.
        if size <= 0:
            return 0
        
        fees = self.calculate_fees(size, price, side, is_maker=False)
        fee_per_contract = fees / size
        adjusted_edge = edge - fee_per_contract
        
        return adjusted_edge


def check_market_liquidity_and_fees(
    market: Dict[str, Any],
    orderbook: Dict[str, Any],
    edge: float,
    price: int,
    size: int,
    side: str,
    liquidity_filter: LiquidityFilter,
    fee_calculator: FeeCalculator
) -> Tuple[bool, str]:
    """
    Check if market passes liquidity filters and is profitable after fees.
    
    Args:
        market: Market data
        orderbook: Orderbook data
        edge: Raw expected value per contract before fees
        price: Order price in cents
        size: Number of contracts
        side: "yes" or "no"
        liquidity_filter: Liquidity filter instance
        fee_calculator: Fee calculator instance
        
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
        edge, price, size, side
    )
    
    if not is_profitable:
        return False, f"Fee check failed: {reason}"
    
    # All checks passed
    logger.info(
        f"{ticker}: ✓ Passed all checks - "
        f"liquid market, ${profit_per_contract:.3f}/contract profit after fees"
    )
    
    return True, f"Liquid and profitable: ${profit_per_contract:.3f}/contract"
