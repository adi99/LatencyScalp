"""
Vig (vigorish) removal utilities for sports betting odds.

Pinnacle odds include a small margin (~2% on liquid markets). This must be
removed before comparing to Kalshi, or you'll think there's edge when there isn't.

Methods implemented:
- Multiplicative
- Power method (default for two-way books)
- Additive method
- Shin method (default for three-way books)
"""

import math
from typing import List, Optional, Tuple
from ..utils.logger import get_logger

logger = get_logger(__name__)


class VigRemover:
    """
    Remove vig (bookmaker margin) from betting odds.
    
    Pinnacle typically has 1.5-2.5% vig on liquid markets.
    Without vig removal, you'll see false edges.
    """
    
    def __init__(self, method: str = "multiplicative", three_way_method: Optional[str] = None):
        """
        Initialize vig remover.

        Args:
            method: Devig method - "multiplicative", "power", "additive" or "shin"
            three_way_method: Method for three-way books (home/draw/away);
                              None uses ``method``
        """
        self.method = method
        self.three_way_method = three_way_method or method
        logger.info(
            f"Initialized vig remover with {method} method "
            f"({self.three_way_method} for three-way books)"
        )
    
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
        
        Raising every probability to the same power takes relatively more
        margin from longshots than from favourites (the favourite-longshot
        bias), unlike the multiplicative method's equal proportional cut.

        Formula: fair_prob = prob^n, where n solves sum(prob^n) = 1.0
        
        Args:
            probabilities: List of implied probabilities (with vig)
            n: Power parameter (auto-calculated if None)
            
        Returns:
            List of fair probabilities (without vig)
        """
        if n is None:
            if not probabilities or any(not 0 < p < 1 for p in probabilities):
                logger.warning("Power devig needs probabilities in (0, 1); using multiplicative")
                return self.remove_vig_multiplicative(probabilities)
            n = self._solve_power_exponent(probabilities)

        # Apply power method
        powered = [p ** n for p in probabilities]
        total = sum(powered)
        
        if total == 0:
            return probabilities
        
        fair_probs = [p / total for p in powered]
        return fair_probs
    
    @staticmethod
    def _solve_power_exponent(probabilities: List[float], tolerance: float = 1e-12) -> float:
        """Exponent k with sum(p ** k) == 1, by bisection.

        For probabilities in (0, 1), sum(p ** k) falls strictly from len(p)
        at k = 0 towards 0, so exactly one k solves it: k > 1 for a book with
        a margin and k < 1 for one below 1. Bisection always converges,
        unlike a fixed step search, which could stop far from the root.
        """
        def excess(k: float) -> float:
            return sum(p ** k for p in probabilities) - 1.0

        low, high = 0.0, 1.0
        while excess(high) > 0:
            low, high = high, high * 2
            if high > 1e6:
                raise ValueError(f"Power devig did not bracket a root for {probabilities}")
        for _ in range(200):
            middle = (low + high) / 2
            if excess(middle) > 0:
                low = middle
            else:
                high = middle
            if high - low < tolerance:
                break
        return (low + high) / 2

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
    
    def remove_vig_shin(
        self,
        probabilities: List[float]
    ) -> List[float]:
        """
        Remove vig using Shin's method.

        Shin treats the margin as the bookmaker's protection against a share
        ``z`` of insider money, which takes relatively more margin from
        longshots. With two outcomes it gives the same result as the additive
        method; it differs from additive and power only with three or more.

        Formula: fair_prob_i = (sqrt(z^2 + 4(1 - z) * p_i^2 / S) - z) / (2(1 - z)),
        where S = sum(p) and z solves sum(fair_prob) = 1.0

        Args:
            probabilities: List of implied probabilities (with vig)

        Returns:
            List of fair probabilities (without vig)
        """
        if not probabilities or any(not 0 < p < 1 for p in probabilities):
            logger.warning("Shin devig needs probabilities in (0, 1); using multiplicative")
            return self.remove_vig_multiplicative(probabilities)
        if sum(probabilities) <= 1.0:
            # No margin to attribute to insiders (z would be negative).
            return self.remove_vig_multiplicative(probabilities)
        return self._shin_probabilities(probabilities, self._solve_shin_z(probabilities))

    @staticmethod
    def _shin_probabilities(probabilities: List[float], z: float) -> List[float]:
        total = sum(probabilities)
        return [
            (math.sqrt(z * z + 4 * (1 - z) * p * p / total) - z) / (2 * (1 - z))
            for p in probabilities
        ]

    @classmethod
    def _solve_shin_z(cls, probabilities: List[float], tolerance: float = 1e-12) -> float:
        """Insider share z with sum(fair_prob) == 1, by bisection.

        For a book summing to S > 1 the fair probabilities sum to sqrt(S) > 1
        at z = 0 and to sum(p^2) / S < 1 as z approaches 1, so a root lies
        in (0, 1).
        """
        def excess(z: float) -> float:
            return sum(cls._shin_probabilities(probabilities, z)) - 1.0

        low, high = 0.0, 1.0 - 1e-9
        for _ in range(200):
            middle = (low + high) / 2
            if excess(middle) > 0:
                low = middle
            else:
                high = middle
            if high - low < tolerance:
                break
        return (low + high) / 2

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
        elif method == "shin":
            fair_probs = self.remove_vig_shin(probabilities)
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

        Args:
            odds_team1: Decimal odds for team 1 win
            odds_draw: Decimal odds for draw
            odds_team2: Decimal odds for team 2 win
            method: Devig method (uses self.three_way_method if None)

        Returns:
            Tuple of (fair_odds_team1, fair_odds_draw, fair_odds_team2)
        """
        fair_odds = self.remove_vig(
            [odds_team1, odds_draw, odds_team2], method or self.three_way_method
        )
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
