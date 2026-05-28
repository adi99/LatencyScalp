"""
Vig (vigorish) removal utilities for sports betting odds.

Pinnacle odds include a small margin (~2% on liquid markets). This must be
removed before comparing to Kalshi, or you'll think there's edge when there isn't.

Methods implemented:
- Multiplicative (most common, recommended)
- Power method
- Additive method
"""

from typing import Dict, List, Optional, Tuple
import math
from ..utils.logger import get_logger

logger = get_logger(__name__)


class VigRemover:
    """
    Remove vig (bookmaker margin) from betting odds.
    
    Pinnacle typically has 1.5-2.5% vig on liquid markets.
    Without vig removal, you'll see false edges.
    """
    
    def __init__(self, method: str = "multiplicative"):
        """
        Initialize vig remover.
        
        Args:
            method: Devig method - "multiplicative", "power", or "additive"
        """
        self.method = method
        logger.info(f"Initialized vig remover with {method} method")
    
    @staticmethod
    def decimal_to_probability(decimal_odds: float) -> float:
        """
        Convert decimal odds to implied probability.
        
        Args:
            decimal_odds: Decimal odds (e.g., 1.91)
            
        Returns:
            Implied probability (0-1)
        """
        if decimal_odds <= 1.0:
            return 0.0
        return 1.0 / decimal_odds
    
    @staticmethod
    def probability_to_decimal(probability: float) -> float:
        """
        Convert probability to decimal odds.
        
        Args:
            probability: Probability (0-1)
            
        Returns:
            Decimal odds
        """
        if probability <= 0 or probability >= 1:
            return 1.0
        return 1.0 / probability
    
    def calculate_overround(self, probabilities: List[float]) -> float:
        """
        Calculate overround (total vig percentage).
        
        Args:
            probabilities: List of implied probabilities
            
        Returns:
            Overround as decimal (e.g., 0.02 = 2% vig)
        """
        total = sum(probabilities)
        overround = total - 1.0
        return overround
    
    def remove_vig_multiplicative(
        self,
        probabilities: List[float]
    ) -> List[float]:
        """
        Remove vig using multiplicative method (most common).
        
        This is the standard method used by most sharp bettors.
        Simply normalizes probabilities to sum to 1.0.
        
        Formula: fair_prob = implied_prob / sum(implied_probs)
        
        Args:
            probabilities: List of implied probabilities (with vig)
            
        Returns:
            List of fair probabilities (without vig)
        """
        total = sum(probabilities)
        if total == 0:
            return probabilities
        
        fair_probs = [p / total for p in probabilities]
        return fair_probs
    
    def remove_vig_power(
        self,
        probabilities: List[float],
        n: Optional[float] = None
    ) -> List[float]:
        """
        Remove vig using power method.
        
        This method assumes vig is distributed proportionally to probability.
        Better for favorites vs underdogs.
        
        Formula: fair_prob = prob^n / sum(prob^n)
        where n is calculated to make sum = 1.0
        
        Args:
            probabilities: List of implied probabilities (with vig)
            n: Power parameter (auto-calculated if None)
            
        Returns:
            List of fair probabilities (without vig)
        """
        if n is None:
            # Calculate n iteratively
            n = 1.0
            for _ in range(100):  # Max 100 iterations
                total = sum(p ** n for p in probabilities)
                if abs(total - 1.0) < 0.0001:
                    break
                # Adjust n
                if total > 1.0:
                    n += 0.01
                else:
                    n -= 0.01
        
        # Apply power method
        powered = [p ** n for p in probabilities]
        total = sum(powered)
        
        if total == 0:
            return probabilities
        
        fair_probs = [p / total for p in powered]
        return fair_probs
    
    def remove_vig_additive(
        self,
        probabilities: List[float]
    ) -> List[float]:
        """
        Remove vig using additive method.
        
        This method subtracts equal vig from each outcome.
        Simple but less accurate than multiplicative.
        
        Formula: fair_prob = implied_prob - (overround / n)
        
        Args:
            probabilities: List of implied probabilities (with vig)
            
        Returns:
            List of fair probabilities (without vig)
        """
        overround = self.calculate_overround(probabilities)
        n = len(probabilities)
        
        fair_probs = [p - (overround / n) for p in probabilities]
        
        # Ensure no negative probabilities
        fair_probs = [max(0.001, p) for p in fair_probs]
        
        # Renormalize to sum to 1.0
        total = sum(fair_probs)
        fair_probs = [p / total for p in fair_probs]
        
        return fair_probs
    
    def remove_vig(
        self,
        odds: List[float],
        method: Optional[str] = None
    ) -> List[float]:
        """
        Remove vig from odds using specified method.
        
        Args:
            odds: List of decimal odds (e.g., [1.91, 2.05])
            method: Devig method (uses self.method if None)
            
        Returns:
            List of fair decimal odds (without vig)
        """
        if method is None:
            method = self.method
        
        # Convert odds to probabilities
        probabilities = [self.decimal_to_probability(o) for o in odds]
        
        # Calculate overround for logging
        overround = self.calculate_overround(probabilities)
        
        # Remove vig based on method
        if method == "multiplicative":
            fair_probs = self.remove_vig_multiplicative(probabilities)
        elif method == "power":
            fair_probs = self.remove_vig_power(probabilities)
        elif method == "additive":
            fair_probs = self.remove_vig_additive(probabilities)
        else:
            logger.warning(f"Unknown method {method}, using multiplicative")
            fair_probs = self.remove_vig_multiplicative(probabilities)
        
        # Convert back to odds
        fair_odds = [self.probability_to_decimal(p) for p in fair_probs]
        
        logger.debug(
            f"Devigged odds: {odds} → {fair_odds} "
            f"(overround: {overround:.2%}, method: {method})"
        )
        
        return fair_odds
    
    def remove_vig_two_way(
        self,
        odds_a: float,
        odds_b: float,
        method: Optional[str] = None
    ) -> Tuple[float, float]:
        """
        Remove vig from two-way market (most common case).
        
        Args:
            odds_a: Decimal odds for outcome A
            odds_b: Decimal odds for outcome B
            method: Devig method (uses self.method if None)
            
        Returns:
            Tuple of (fair_odds_a, fair_odds_b)
        """
        fair_odds = self.remove_vig([odds_a, odds_b], method)
        return fair_odds[0], fair_odds[1]
    
    def remove_vig_three_way(
        self,
        odds_team1: float,
        odds_draw: float,
        odds_team2: float,
        method: Optional[str] = None
    ) -> Tuple[float, float, float]:
        """
        Remove vig from three-way market (soccer/football).
        
        Three-way markets have Team1 Win, Draw, Team2 Win outcomes.
        Uses same devig logic as two-way, just with 3 outcomes.
        
        Args:
            odds_team1: Decimal odds for team 1 win
            odds_draw: Decimal odds for draw
            odds_team2: Decimal odds for team 2 win
            method: Devig method (uses self.method if None)
            
        Returns:
            Tuple of (fair_odds_team1, fair_odds_draw, fair_odds_team2)
        """
        fair_odds = self.remove_vig([odds_team1, odds_draw, odds_team2], method)
        return fair_odds[0], fair_odds[1], fair_odds[2]
    
    def get_fair_probability(
        self,
        odds: float,
        opposing_odds: float,
        method: Optional[str] = None
    ) -> float:
        """
        Get fair probability for one side of a two-way market.
        
        Args:
            odds: Decimal odds for the side we want
            opposing_odds: Decimal odds for the other side
            method: Devig method (uses self.method if None)
            
        Returns:
            Fair probability (0-1) without vig
        """
        fair_odds_a, _ = self.remove_vig_two_way(odds, opposing_odds, method)
        fair_prob = self.decimal_to_probability(fair_odds_a)
        return fair_prob


def compare_devig_methods(odds: List[float]) -> Dict[str, List[float]]:
    """
    Compare all devig methods for given odds.
    
    Useful for understanding differences between methods.
    
    Args:
        odds: List of decimal odds
        
    Returns:
        Dictionary mapping method name to fair odds
    """
    remover = VigRemover()
    
    results = {}
    for method in ["multiplicative", "power", "additive"]:
        fair_odds = remover.remove_vig(odds, method=method)
        results[method] = fair_odds
    
    return results


def calculate_pinnacle_vig(home_odds: float, away_odds: float) -> float:
    """
    Calculate Pinnacle's vig percentage for a two-way market.
    
    Args:
        home_odds: Decimal odds for home team
        away_odds: Decimal odds for away team
        
    Returns:
        Vig percentage (e.g., 0.02 = 2% vig)
    """
    home_prob = 1.0 / home_odds
    away_prob = 1.0 / away_odds
    total_prob = home_prob + away_prob
    vig = total_prob - 1.0
    return vig


# Example usage and testing
if __name__ == "__main__":
    # Example: Pinnacle odds for NFL game
    home_odds = 1.91  # -110 in American odds
    away_odds = 1.91  # -110 in American odds
    
    print("=" * 60)
    print("VIG REMOVAL EXAMPLE")
    print("=" * 60)
    
    # Calculate vig
    vig = calculate_pinnacle_vig(home_odds, away_odds)
    print(f"\nPinnacle odds: Home {home_odds}, Away {away_odds}")
    print(f"Vig: {vig:.2%}")
    
    # Compare methods
    print("\nFair odds by method:")
    results = compare_devig_methods([home_odds, away_odds])
    for method, fair_odds in results.items():
        print(f"  {method:15s}: {fair_odds[0]:.3f} / {fair_odds[1]:.3f}")
    
    # Show probabilities
    print("\nFair probabilities (multiplicative method):")
    remover = VigRemover(method="multiplicative")
    fair_home, fair_away = remover.remove_vig_two_way(home_odds, away_odds)
    fair_home_prob = remover.decimal_to_probability(fair_home)
    fair_away_prob = remover.decimal_to_probability(fair_away)
    print(f"  Home: {fair_home_prob:.2%}")
    print(f"  Away: {fair_away_prob:.2%}")
    print(f"  Total: {fair_home_prob + fair_away_prob:.2%}")
    
    print("\n" + "=" * 60)
