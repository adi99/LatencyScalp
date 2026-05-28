"""
Edge calculation for latency arbitrage trading.

This module calculates trading edge by comparing Pinnacle fair odds (after vig removal)
to Kalshi market prices, accounting for Kalshi's parabolic fee structure.

Edge Formula:
    Edge = Fair Probability - Kalshi Implied Probability - Round-Trip Fees

Where:
    - Fair Probability: Pinnacle odds after vig removal (Stage 2 of pipeline)
    - Kalshi Implied Probability: Current Kalshi market price / 100
    - Round-Trip Fees: Entry fee + Exit fee (using parabolic formula)

Kalshi Fee Structure (2026):
    - Formula: 0.07 × P × (1-P) per side for takers
    - Maximum: $0.0175 (1.75¢) at 50¢
    - Fee-free zones: <2¢ or >98¢
    - Round-trip: 2 × one-way fee (always buy + sell)

Example:
    Pinnacle fair: 55% (after vig removal)
    Kalshi YES ask: 50¢
    Edge = 0.55 - 0.50 - fees = ~3% (after accounting for round-trip fees)
"""

from typing import Dict, Any, Optional, Tuple
import math

from ..utils.logger import get_logger
from ..utils.vig_removal import VigRemover

logger = get_logger(__name__)


class EdgeCalculator:
    """
    Calculate trading edge for latency arbitrage opportunities.
    
    This calculator:
    1. Removes vig from Pinnacle odds (if not already done)
    2. Compares to Kalshi market prices
    3. Accounts for Kalshi's parabolic fee structure
    4. Returns net edge after all costs
    """
    
    def __init__(
        self,
        devig_method: str = "multiplicative",
        fee_coefficient: float = 0.07,
        maker_fee_coefficient: float = 0.0175,
        min_fee: float = 0.00,
        max_fee: float = 0.02,
        fee_free_min_price: int = 0,
        fee_free_max_price: int = 100
    ):
        """
        Initialize edge calculator.
        
        Args:
            devig_method: Method for vig removal ("multiplicative", "power", "additive")
            fee_coefficient: Kalshi taker fee coefficient (0.07)
            maker_fee_coefficient: Kalshi maker fee coefficient (0.0175)
            min_fee: Minimum fee per contract in dollars
            max_fee: Maximum fee per contract in dollars
            fee_free_min_price: Price below which no fees apply (disabled by default)
            fee_free_max_price: Price above which no fees apply (disabled by default)
        """
        self.vig_remover = VigRemover(method=devig_method)
        self.fee_coefficient = fee_coefficient
        self.maker_fee_coefficient = maker_fee_coefficient
        self.min_fee = min_fee
        self.max_fee = max_fee
        self.fee_free_min_price = fee_free_min_price
        self.fee_free_max_price = fee_free_max_price
        
        logger.info(
            f"Initialized edge calculator: "
            f"devig={devig_method}, "
            f"taker_fee={fee_coefficient}, "
            f"maker_fee={maker_fee_coefficient}, "
            f"fee_free=<{fee_free_min_price}¢ or >{fee_free_max_price}¢"
        )
    
    def calculate_kalshi_fee(
        self,
        price: int,
        side: str = "yes",
        is_maker: bool = False
    ) -> float:
        """
        Calculate Kalshi fee per contract using official formula.
        
        Official Kalshi formula (per side):
        - Taker: ceil(0.07 × P × (1-P) × 100) / 100
        - Maker: ceil(0.0175 × P × (1-P) × 100) / 100 [exactly 25% of taker]
        
        Where:
        - P = price in dollars (50 cents = 0.5)
        - ceil = rounds UP to the next cent
        - × 100 / 100 converts to cents for ceiling, then back to dollars
        
        Source: https://kalshi.com/docs/kalshi-fee-schedule.pdf
        
        Args:
            price: Order price in cents
            side: "yes" or "no"
            is_maker: True if maker order (limit), False if taker (market)
            
        Returns:
            Fee per contract in dollars (one-way)
        """
        # Determine effective price for fee calculation
        if side == "yes":
            effective_price = price
        else:
            effective_price = 100 - price
        
        # Check if price is in fee-free range
        if effective_price < self.fee_free_min_price or effective_price > self.fee_free_max_price:
            return 0.0
        
        # Convert to dollars
        price_dollars = effective_price / 100.0
        
        # Choose coefficient based on maker/taker
        coefficient = self.maker_fee_coefficient if is_maker else self.fee_coefficient
        
        # Kalshi's official parabolic fee formula (for 1 contract)
        # Formula: ceil(coefficient × P × (1-P) × 100) / 100
        fee_raw = coefficient * price_dollars * (1 - price_dollars)
        
        # Round UP to the next cent (Kalshi's ceiling function)
        one_way_fee = math.ceil(fee_raw * 100) / 100
        
        return max(self.min_fee, min(self.max_fee, one_way_fee))
    
    def calculate_round_trip_fee(
        self,
        entry_price: int,
        exit_price: Optional[int] = None,
        side: str = "yes",
        is_maker: bool = False
    ) -> float:
        """
        Calculate round-trip fee (entry + exit) per contract.
        
        For latency arbitrage, we ALWAYS pay round-trip fees because:
        - Entry: Buy at current price
        - Exit: Sell when Kalshi converges to Pinnacle fair value
        
        Args:
            entry_price: Entry price in cents
            exit_price: Exit price in cents (uses entry_price if None)
            side: "yes" or "no"
            is_maker: True if maker orders, False if taker
            
        Returns:
            Round-trip fee per contract in dollars
        """
        # Calculate entry fee
        entry_fee = self.calculate_kalshi_fee(entry_price, side, is_maker)
        
        # Calculate exit fee (assume same price if not provided)
        if exit_price is None:
            exit_price = entry_price
        
        exit_fee = self.calculate_kalshi_fee(exit_price, side, is_maker)
        
        # Round-trip fee
        round_trip_fee = entry_fee + exit_fee
        
        return round_trip_fee
    
    def calculate_edge(
        self,
        fair_probability: float,
        kalshi_price: int,
        side: str = "yes",
        is_maker: bool = False,
        exit_price: Optional[int] = None
    ) -> float:
        """
        Calculate net edge after fees.
        
        Edge Formula:
            Edge = Fair Probability - Kalshi Implied Probability - Fee Percentage
        
        Where:
            - Fair Probability: Pinnacle odds after vig removal
            - Kalshi Implied Probability: kalshi_price / 100
            - Fee Percentage: Round-trip fees as percentage of capital at risk
        
        Args:
            fair_probability: Fair probability from Pinnacle (0-1, after vig removal)
            kalshi_price: Kalshi market price in cents
            side: "yes" or "no"
            is_maker: True if maker orders, False if taker
            exit_price: Expected exit price in cents (for fee calculation)
            
        Returns:
            Net edge as decimal (e.g., 0.03 = 3% edge)
        """
        # Calculate Kalshi implied probability
        kalshi_implied_prob = kalshi_price / 100.0
        
        # Calculate raw edge (before fees)
        raw_edge = fair_probability - kalshi_implied_prob
        
        # Calculate round-trip fees per contract
        round_trip_fee = self.calculate_round_trip_fee(
            entry_price=kalshi_price,
            exit_price=exit_price,
            side=side,
            is_maker=is_maker
        )
        
        # Buying either YES or NO at ``kalshi_price`` costs that traded
        # contract price. The complementary price is the implied opposite ask,
        # not the buyer's capital at risk.
        capital_at_risk = kalshi_price / 100.0
        
        # Convert fees to percentage of capital at risk
        if capital_at_risk > 0:
            fee_percentage = round_trip_fee / capital_at_risk
        else:
            fee_percentage = 0.0
        
        # Net edge after fees
        net_edge = raw_edge - fee_percentage
        
        logger.debug(
            f"Edge calculation: fair={fair_probability:.2%}, "
            f"kalshi={kalshi_implied_prob:.2%}, "
            f"raw_edge={raw_edge:.2%}, "
            f"fees={fee_percentage:.2%}, "
            f"net_edge={net_edge:.2%}"
        )
        
        return net_edge
    
    def calculate_edge_both_sides(
        self,
        fair_probability: float,
        kalshi_yes_ask: int,
        kalshi_no_ask: int,
        is_maker: bool = False
    ) -> Tuple[float, float]:
        """
        Calculate edge for both YES and NO sides.
        
        Args:
            fair_probability: Fair probability for YES side (0-1)
            kalshi_yes_ask: Kalshi YES ask price in cents
            kalshi_no_ask: Kalshi NO ask price in cents
            is_maker: True if maker orders, False if taker
            
        Returns:
            Tuple of (yes_edge, no_edge)
        """
        # Calculate YES edge
        yes_edge = self.calculate_edge(
            fair_probability=fair_probability,
            kalshi_price=kalshi_yes_ask,
            side="yes",
            is_maker=is_maker
        )
        
        # Calculate NO edge (inverse probability)
        no_fair_prob = 1.0 - fair_probability
        no_edge = self.calculate_edge(
            fair_probability=no_fair_prob,
            kalshi_price=kalshi_no_ask,
            side="no",
            is_maker=is_maker
        )
        
        return yes_edge, no_edge
    
    def calculate_edge_from_odds(
        self,
        pinnacle_home_odds: float,
        pinnacle_away_odds: float,
        kalshi_price: int,
        side: str = "yes",
        is_home: bool = True,
        is_maker: bool = False
    ) -> float:
        """
        Calculate edge from raw Pinnacle decimal odds.
        
        This method:
        1. Removes vig from Pinnacle odds
        2. Extracts fair probability for the relevant side
        3. Calculates edge vs Kalshi price
        
        Args:
            pinnacle_home_odds: Pinnacle decimal odds for home team
            pinnacle_away_odds: Pinnacle decimal odds for away team
            kalshi_price: Kalshi market price in cents
            side: "yes" or "no"
            is_home: True if betting on home team, False for away
            is_maker: True if maker orders, False if taker
            
        Returns:
            Net edge as decimal
        """
        # Remove vig from Pinnacle odds
        fair_home_odds, fair_away_odds = self.vig_remover.remove_vig_two_way(
            pinnacle_home_odds,
            pinnacle_away_odds
        )
        
        # Convert to probabilities
        fair_home_prob = self.vig_remover.decimal_to_probability(fair_home_odds)
        fair_away_prob = self.vig_remover.decimal_to_probability(fair_away_odds)
        
        # Select relevant probability
        fair_prob = fair_home_prob if is_home else fair_away_prob
        
        # Calculate edge
        edge = self.calculate_edge(
            fair_probability=fair_prob,
            kalshi_price=kalshi_price,
            side=side,
            is_maker=is_maker
        )
        
        return edge
    
    def calculate_expected_value(
        self,
        edge: float,
        price: int,
        size: int,
        side: str = "yes"
    ) -> float:
        """
        Calculate expected value (EV) in dollars.
        
        EV = Edge × Capital at Risk
        
        Args:
            edge: Net edge as decimal (after fees)
            price: Order price in cents
            size: Number of contracts
            side: "yes" or "no"
            
        Returns:
            Expected value in dollars
        """
        # Buying either contract side at ``price`` risks that traded price.
        capital_at_risk = (price / 100.0) * size
        
        # Expected value
        ev = edge * capital_at_risk
        
        return ev
    
    def calculate_breakeven_edge(
        self,
        price: int,
        side: str = "yes",
        is_maker: bool = False
    ) -> float:
        """
        Calculate minimum edge needed to break even after fees.
        
        This is useful for setting minimum edge thresholds.
        
        Args:
            price: Order price in cents
            side: "yes" or "no"
            is_maker: True if maker orders, False if taker
            
        Returns:
            Breakeven edge as decimal
        """
        # Calculate round-trip fees
        round_trip_fee = self.calculate_round_trip_fee(
            entry_price=price,
            side=side,
            is_maker=is_maker
        )
        
        # Buying either contract side at ``price`` risks that traded price.
        capital_at_risk = price / 100.0
        
        # Breakeven edge
        if capital_at_risk > 0:
            breakeven_edge = round_trip_fee / capital_at_risk
        else:
            breakeven_edge = 0.0
        
        return breakeven_edge
    
    def validate_edge(
        self,
        edge: float,
        min_edge_threshold: float,
        price: int,
        side: str = "yes"
    ) -> Tuple[bool, str]:
        """
        Validate if edge meets minimum threshold and is profitable.
        
        Args:
            edge: Calculated edge
            min_edge_threshold: Minimum edge threshold
            price: Order price in cents
            side: "yes" or "no"
            
        Returns:
            Tuple of (is_valid, reason)
        """
        # Check if edge meets threshold
        if edge < min_edge_threshold:
            return False, f"Edge {edge:.2%} < threshold {min_edge_threshold:.2%}"
        
        # Check if edge is positive (profitable after fees)
        if edge <= 0:
            return False, f"Edge {edge:.2%} is not profitable after fees"
        
        return True, f"Valid net edge: {edge:.2%}"
    
    def get_fee_statistics(
        self,
        price_range: range = range(1, 100)
    ) -> Dict[str, Any]:
        """
        Get fee statistics across price range.
        
        Useful for understanding fee structure.
        
        Args:
            price_range: Range of prices to analyze (cents)
            
        Returns:
            Dictionary with fee statistics
        """
        fees = []
        for price in price_range:
            fee = self.calculate_kalshi_fee(price, side="yes", is_maker=False)
            fees.append(fee)
        
        return {
            'min_fee': min(fees),
            'max_fee': max(fees),
            'avg_fee': sum(fees) / len(fees),
            'fee_at_50': self.calculate_kalshi_fee(50, side="yes", is_maker=False),
            'breakeven_edge_at_50': self.calculate_breakeven_edge(50, side="yes", is_maker=False)
        }


# Example usage and testing
if __name__ == "__main__":
    print("=" * 60)
    print("EDGE CALCULATOR EXAMPLE")
    print("=" * 60)
    
    # Initialize calculator
    calculator = EdgeCalculator(devig_method="multiplicative")
    
    # Example: NFL game
    print("\nExample: NFL Game")
    print("-" * 60)
    
    # Pinnacle odds (with vig)
    pinnacle_home_odds = 1.91  # -110 in American odds
    pinnacle_away_odds = 1.91  # -110 in American odds
    
    # Kalshi prices
    kalshi_yes_ask = 48  # 48 cents
    kalshi_no_ask = 52   # 52 cents
    
    print(f"Pinnacle odds: Home {pinnacle_home_odds}, Away {pinnacle_away_odds}")
    print(f"Kalshi prices: YES {kalshi_yes_ask}¢, NO {kalshi_no_ask}¢")
    
    # Calculate edge for home team YES
    edge = calculator.calculate_edge_from_odds(
        pinnacle_home_odds=pinnacle_home_odds,
        pinnacle_away_odds=pinnacle_away_odds,
        kalshi_price=kalshi_yes_ask,
        side="yes",
        is_home=True,
        is_maker=False
    )
    
    print(f"\nHome team YES edge: {edge:.2%}")
    
    # Calculate expected value
    size = 10  # 10 contracts
    ev = calculator.calculate_expected_value(edge, kalshi_yes_ask, size, side="yes")
    print(f"Expected value (10 contracts): ${ev:.2f}")
    
    # Calculate breakeven edge
    breakeven = calculator.calculate_breakeven_edge(kalshi_yes_ask, side="yes")
    print(f"Breakeven edge at {kalshi_yes_ask}¢: {breakeven:.2%}")
    
    # Validate edge
    is_valid, reason = calculator.validate_edge(
        edge=edge,
        min_edge_threshold=0.02,  # 2% minimum
        price=kalshi_yes_ask,
        side="yes"
    )
    print(f"Edge validation: {is_valid} - {reason}")
    
    # Fee statistics
    print("\n" + "=" * 60)
    print("FEE STATISTICS")
    print("=" * 60)
    
    stats = calculator.get_fee_statistics()
    print(f"Min fee: ${stats['min_fee']:.4f}")
    print(f"Max fee: ${stats['max_fee']:.4f}")
    print(f"Avg fee: ${stats['avg_fee']:.4f}")
    print(f"Fee at 50¢: ${stats['fee_at_50']:.4f}")
    print(f"Breakeven edge at 50¢: {stats['breakeven_edge_at_50']:.2%}")
    
    print("\n" + "=" * 60)
