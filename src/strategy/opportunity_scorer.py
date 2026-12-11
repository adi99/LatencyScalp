"""
Opportunity scoring and prioritization for selective order execution.

With Kalshi's write-token budget, we can't fire on every edge.
This module scores opportunities to prioritize the best trades.
"""

import time
from typing import Callable, Dict, List, Optional, Any
from dataclasses import dataclass, field
from datetime import datetime
from ..utils.logger import get_logger

logger = get_logger(__name__)


@dataclass
class Opportunity:
    """Represents a trading opportunity."""
    
    ticker: str
    side: str  # "yes" or "no"
    action: str  # "buy" or "sell"
    price: int  # Kalshi price in cents
    size: int  # Number of contracts
    edge: float  # Edge percentage (e.g., 0.05 = 5%)
    
    # Scoring factors
    liquidity_score: float = 0.0  # 0-1, higher is better
    edge_score: float = 0.0  # 0-1, higher is better
    size_score: float = 0.0  # 0-1, higher is better
    urgency_score: float = 0.0  # 0-1, higher is more urgent
    
    # Metadata
    timestamp: float = field(default_factory=time.time)
    expected_value: float = 0.0
    total_score: float = 0.0
    execution: Dict[str, Any] = field(default_factory=dict)
    # Pinnacle's max stake behind the triggering alert; None when unknown.
    # It orders queued opportunities but never changes total_score.
    pinnacle_limit: Optional[float] = None
    
    def __post_init__(self):
        """Calculate total score after initialization."""
        self.calculate_total_score()
    
    def calculate_total_score(self):
        """
        Calculate weighted total score.
        
        Weights:
        - Edge: 40% (most important - need real edge)
        - Liquidity: 30% (avoid slippage)
        - Size: 20% (bigger is better)
        - Urgency: 10% (time-sensitive opportunities)
        """
        self.total_score = (
            self.edge_score * 0.40 +
            self.liquidity_score * 0.30 +
            self.size_score * 0.20 +
            self.urgency_score * 0.10
        )
    
    def age_seconds(self) -> float:
        """Get age of opportunity in seconds."""
        return time.time() - self.timestamp
    
    def is_stale(self, max_age_seconds: float = 5.0) -> bool:
        """Check if opportunity is stale."""
        return self.age_seconds() > max_age_seconds


class OpportunityScorer:
    """
    Score and prioritize trading opportunities.
    
    With rate limits, we need to be selective about which trades to execute.
    This class scores opportunities based on multiple factors.
    """
    
    def __init__(
        self,
        min_edge_threshold: float = 0.02,
        min_total_score: float = 0.6,
        max_opportunities: int = 100,
        opportunity_ttl: float = 5.0,
        limit_rank_weight: float = 0.0,
        on_drop: Optional[Callable[[Opportunity, str], None]] = None,
    ):
        """
        Initialize opportunity scorer.
        
        Args:
            min_edge_threshold: Minimum edge to consider (e.g., 0.02 = 2%)
            min_total_score: Minimum total score to execute (0-1)
            max_opportunities: Maximum opportunities to track
            opportunity_ttl: Time-to-live for opportunities in seconds
            limit_rank_weight: Ranking bonus for the largest Pinnacle limit
                among queued opportunities (see rank_score); 0 ranks by
                total_score alone
        """
        self.min_edge_threshold = min_edge_threshold
        self.min_total_score = min_total_score
        self.max_opportunities = max_opportunities
        self.opportunity_ttl = opportunity_ttl
        self.limit_rank_weight = limit_rank_weight
        self.on_drop = on_drop
        self.clock = time
        
        # Track opportunities
        self.opportunities: List[Opportunity] = []
        
        # Cleanup optimization: only cleanup periodically
        self._last_cleanup_time = self.clock.time()
        self._cleanup_interval = 1.0  # Cleanup every 1 second max
        
        logger.info(
            f"Initialized opportunity scorer: "
            f"min_edge={min_edge_threshold:.1%}, "
            f"min_score={min_total_score:.2f}, "
            f"max_opps={max_opportunities}"
        )
    
    def score_opportunity(
        self,
        ticker: str,
        side: str,
        action: str,
        price: int,
        size: int,
        edge: float,
        market: Dict[str, Any],
        orderbook: Dict[str, Any],
        expected_value: float = 0.0,
        pinnacle_limit: Optional[float] = None,
    ) -> Optional[Opportunity]:
        """
        Score a trading opportunity with input validation.
        
        Args:
            ticker: Market ticker
            side: "yes" or "no"
            action: "buy" or "sell"
            price: Kalshi price in cents
            size: Number of contracts
            edge: Edge percentage
            market: Market metadata
            orderbook: Orderbook data
            expected_value: Expected value in dollars
            pinnacle_limit: Pinnacle's max stake behind the signal, for ranking
            
        Returns:
            Opportunity object if it meets minimum thresholds, None otherwise
        """
        # Input validation
        if not ticker or not isinstance(ticker, str):
            logger.warning(f"Invalid ticker: {ticker}")
            return None
        
        if side not in ["yes", "no"]:
            logger.warning(f"Invalid side '{side}' for {ticker}, must be 'yes' or 'no'")
            return None
        
        if action not in ["buy", "sell"]:
            logger.warning(f"Invalid action '{action}' for {ticker}, must be 'buy' or 'sell'")
            return None
        
        if not isinstance(price, (int, float)) or price < 0 or price > 100:
            logger.warning(f"Invalid price {price} for {ticker}, must be 0-100 cents")
            return None
        
        if not isinstance(size, int) or size <= 0:
            logger.warning(f"Invalid size {size} for {ticker}, must be positive integer")
            return None
        
        if not isinstance(edge, (int, float)):
            logger.warning(f"Invalid edge type {type(edge)} for {ticker}, must be numeric")
            return None
        
        # Edge sanity checks
        if edge < -1.0 or edge > 1.0:
            logger.warning(f"Absurd edge {edge:.2%} for {ticker}, must be between -100% and +100%")
            return None
        
        if edge < 0:
            logger.debug(f"Negative edge {edge:.2%} for {ticker}, skipping")
            return None
        
        # Market validation
        if not isinstance(market, dict):
            logger.warning(f"Invalid market data type {type(market)} for {ticker}")
            return None
        
        if not isinstance(orderbook, dict):
            logger.warning(f"Invalid orderbook data type {type(orderbook)} for {ticker}")
            return None
        
        # Check minimum edge threshold
        if edge < self.min_edge_threshold:
            logger.debug(
                f"Edge {edge:.2%} for {ticker} below scorer minimum "
                f"{self.min_edge_threshold:.2%}, skipping"
            )
            return None
        
        # Calculate individual scores
        edge_score = self._calculate_edge_score(edge)
        liquidity_score = self._calculate_liquidity_score(market, orderbook, price, side)
        size_score = self._calculate_size_score(size, expected_value)
        urgency_score = self._calculate_urgency_score(edge, market)
        
        # Create opportunity
        opp = Opportunity(
            ticker=ticker,
            side=side,
            action=action,
            price=price,
            size=size,
            edge=edge,
            edge_score=edge_score,
            liquidity_score=liquidity_score,
            size_score=size_score,
            urgency_score=urgency_score,
            expected_value=expected_value,
            pinnacle_limit=pinnacle_limit,
        )
        opp.timestamp = self.clock.time()
        
        # Check minimum total score
        if opp.total_score < self.min_total_score:
            logger.debug(
                f"Opportunity {ticker} {side} rejected: "
                f"score {opp.total_score:.2f} < {self.min_total_score:.2f}"
            )
            return None
        
        logger.info(
            f"✨ Opportunity scored: {ticker} {side} - "
            f"Edge: {edge:.1%}, Score: {opp.total_score:.2f}, EV: ${expected_value:.2f}"
        )
        
        return opp
    
    def _calculate_edge_score(self, edge: float) -> float:
        """
        Calculate edge score (0-1).
        
        Higher edge = higher score
        Diminishing returns after 10% edge
        
        Args:
            edge: Edge percentage (e.g., 0.05 = 5%)
            
        Returns:
            Score from 0-1
        """
        # Normalize edge to 0-1 scale
        # 2% edge = 0.2, 5% edge = 0.5, 10% edge = 1.0
        if edge <= 0:
            return 0.0
        
        # Use logarithmic scale for diminishing returns
        score = min(1.0, edge / 0.10)  # 10% edge = 1.0
        
        return score
    
    def _calculate_liquidity_score(
        self,
        market: Dict[str, Any],
        orderbook: Dict[str, Any],
        price: int,
        side: str
    ) -> float:
        """
        Calculate liquidity score (0-1).
        
        Factors:
        - Daily volume
        - Orderbook depth at our price
        - Bid-ask spread
        - Number of price levels
        
        Args:
            market: Market metadata
            orderbook: Orderbook data
            price: Our target price
            side: "yes" or "no"
            
        Returns:
            Score from 0-1
        """
        score = 0.0
        
        # Factor 1: Daily volume (25% weight)
        volume = market.get('volume_24h', market.get('volume', 0))
        if volume >= 50000:
            volume_score = 1.0
        elif volume >= 20000:
            volume_score = 0.8
        elif volume >= 10000:
            volume_score = 0.6
        elif volume >= 5000:
            volume_score = 0.4
        else:
            volume_score = 0.2
        score += volume_score * 0.25
        
        # Factor 2: Orderbook depth (40% weight)
        depth_at_price = self._get_depth_at_price(orderbook, price, side)
        if depth_at_price >= 100:
            depth_score = 1.0
        elif depth_at_price >= 50:
            depth_score = 0.8
        elif depth_at_price >= 25:
            depth_score = 0.6
        elif depth_at_price >= 10:
            depth_score = 0.4
        else:
            depth_score = 0.2
        score += depth_score * 0.40
        
        # Factor 3: Bid-ask spread (20% weight)
        spread = self._get_bid_ask_spread(orderbook, side)
        if spread <= 0.02:  # 2 cents
            spread_score = 1.0
        elif spread <= 0.05:  # 5 cents
            spread_score = 0.7
        elif spread <= 0.10:  # 10 cents
            spread_score = 0.4
        else:
            spread_score = 0.2
        score += spread_score * 0.20
        
        # Factor 4: Number of price levels (15% weight)
        num_levels = len(orderbook.get(side, []))
        if num_levels >= 5:
            levels_score = 1.0
        elif num_levels >= 3:
            levels_score = 0.7
        elif num_levels >= 2:
            levels_score = 0.5
        else:
            levels_score = 0.3
        score += levels_score * 0.15
        
        return min(1.0, score)
    
    def _calculate_size_score(self, size: int, expected_value: float) -> float:
        """
        Calculate size score (0-1).
        
        Larger positions with higher EV get higher scores.
        
        Args:
            size: Number of contracts
            expected_value: Expected value in dollars
            
        Returns:
            Score from 0-1
        """
        # Combine size and EV
        # Size: 10 contracts = 0.2, 50 contracts = 1.0
        size_component = min(1.0, size / 50.0)
        
        # EV: $5 = 0.5, $10 = 1.0
        ev_component = min(1.0, expected_value / 10.0)
        
        # Weighted average (60% size, 40% EV)
        score = size_component * 0.6 + ev_component * 0.4
        
        return score
    
    def _calculate_urgency_score(self, edge: float, market: Dict[str, Any]) -> float:
        """
        Calculate urgency score (0-1).
        
        Factors:
        - Edge magnitude (larger edges are more urgent)
        - Time to event (closer events are more urgent)
        - Market volatility
        
        Args:
            edge: Edge percentage
            market: Market metadata
            
        Returns:
            Score from 0-1
        """
        score = 0.0
        
        # Factor 1: Edge magnitude (50% weight)
        # Larger edges are more likely to disappear quickly
        if edge >= 0.10:  # 10%+ edge
            edge_urgency = 1.0
        elif edge >= 0.05:  # 5%+ edge
            edge_urgency = 0.7
        elif edge >= 0.03:  # 3%+ edge
            edge_urgency = 0.5
        else:
            edge_urgency = 0.3
        score += edge_urgency * 0.50
        
        # Factor 2: Time to event (30% weight)
        # Closer events have more urgent pricing
        close_time = market.get('close_time')
        if close_time:
            try:
                # Parse close_time (Kalshi returns ISO format string like "2024-05-14T20:00:00Z")
                if isinstance(close_time, str):
                    close_time_dt = datetime.fromisoformat(close_time.replace("Z", "+00:00"))
                    close_time_timestamp = close_time_dt.timestamp()
                elif isinstance(close_time, datetime):
                    close_time_timestamp = close_time.timestamp()
                else:
                    # Assume it's already a timestamp
                    close_time_timestamp = float(close_time)
                
                # Calculate hours until close
                hours_until_close = (close_time_timestamp - self.clock.time()) / 3600
                
                if hours_until_close <= 1:
                    time_urgency = 1.0
                elif hours_until_close <= 4:
                    time_urgency = 0.8
                elif hours_until_close <= 24:
                    time_urgency = 0.5
                else:
                    time_urgency = 0.3
                score += time_urgency * 0.30
            except (ValueError, AttributeError, TypeError) as e:
                logger.debug(f"Could not parse close_time '{close_time}': {e}")
                score += 0.5 * 0.30  # Default if parsing fails
        else:
            score += 0.5 * 0.30  # Default if no close time
        
        # Factor 3: Market status (20% weight)
        # Live events are more urgent
        status = market.get('status', '')
        if 'live' in status.lower():
            status_urgency = 1.0
        elif 'open' in status.lower():
            status_urgency = 0.6
        else:
            status_urgency = 0.3
        score += status_urgency * 0.20
        
        return min(1.0, score)
    
    def _get_depth_at_price(
        self,
        orderbook: Dict[str, Any],
        price: int,
        side: str
    ) -> int:
        """Get orderbook depth at specific price."""
        levels = orderbook.get(side, [])
        for level in levels:
            if level.get('price') == price:
                return level.get('size', level.get('quantity', 0))
        return 0
    
    def _get_bid_ask_spread(self, orderbook: Dict[str, Any], side: str) -> float:
        """
        Get bid-ask spread for the specified side.
        
        For YES side: spread between YES bid and YES ask
        For NO side: spread between NO bid and NO ask
        
        Args:
            orderbook: Orderbook with 'yes' and 'no' levels
            side: 'yes' or 'no' - which contract's spread to calculate
            
        Returns:
            Spread in dollars (e.g., 0.02 for 2 cent spread)
        """
        # Get the levels for the requested side
        side_levels = orderbook.get(side, [])
        
        if not side_levels:
            return 1.0  # Wide spread if no data
        
        # Find best bid and ask for this side
        best_bid = max(
            (l.get('price', 0) for l in side_levels if l.get('type') == 'bid'),
            default=0
        )
        best_ask = min(
            (l.get('price', 99) for l in side_levels if l.get('type') == 'ask'),
            default=99
        )
        
        # Calculate spread in dollars
        spread = (best_ask - best_bid) / 100.0
        return spread
    
    def add_opportunity(self, opportunity: Opportunity):
        """
        Add opportunity to tracking list with optimized cleanup.
        
        Args:
            opportunity: Opportunity to add
        """
        # Lazy cleanup: only cleanup if enough time has passed
        current_time = self.clock.time()
        if current_time - self._last_cleanup_time >= self._cleanup_interval:
            self.expire_opportunities()
            self._last_cleanup_time = current_time
        
        # Keep one opportunity per market/side/action. Repeated odds updates
        # for the same game would otherwise queue one buy per update; the
        # newest reflects the latest prices and is revalidated before use.
        key = (opportunity.ticker, opportunity.side, opportunity.action)
        self._drop_opportunities(
            lambda existing: (existing.ticker, existing.side, existing.action) == key,
            "superseded",
        )
        self.opportunities.append(opportunity)
        
        self._sort_by_rank()
        
        # Limit to max opportunities
        if len(self.opportunities) > self.max_opportunities:
            removed = self.opportunities[self.max_opportunities:]
            self.opportunities = self.opportunities[:self.max_opportunities]
            self._notify_drops(removed, "ranking_queue_full")
        
        logger.debug(f"Tracking {len(self.opportunities)} opportunities")
    
    def get_best_opportunities(self, limit: int = 10) -> List[Opportunity]:
        """
        Get best opportunities sorted by score with optimized cleanup.
        
        Args:
            limit: Maximum number of opportunities to return
            
        Returns:
            List of best opportunities
        """
        # Lazy cleanup: only cleanup if enough time has passed
        current_time = self.clock.time()
        if current_time - self._last_cleanup_time >= self._cleanup_interval:
            self.expire_opportunities()
            self._last_cleanup_time = current_time
        
        # Limits are ranked relative to the current queue, which may have
        # changed since the last insertion.
        self._sort_by_rank()
        return self.opportunities[:limit]

    def pop_best_opportunities(self, limit: int = 10) -> List[Opportunity]:
        """
        Remove and return the highest-scored fresh opportunities.

        This is used by selective execution so a chosen opportunity cannot be
        submitted repeatedly by later flushes.
        """
        best = self.get_best_opportunities(limit=limit)
        if best:
            selected_ids = {id(opportunity) for opportunity in best}
            self.opportunities = [
                opportunity for opportunity in self.opportunities
                if id(opportunity) not in selected_ids
            ]
        return best
    
    def rank_score(self, opportunity: Opportunity, max_limit: Optional[float] = None) -> float:
        """Queue order: total_score plus a bonus for a larger Pinnacle limit.

        The bonus is ``limit_rank_weight × limit / largest limit queued``, so
        the move Pinnacle backs with the most money gains the full weight and
        an unknown limit gains nothing. Limits are compared only with each
        other, so no unit or scale is assumed. Admission still uses
        total_score against min_total_score.
        """
        value = ((opportunity.execution or {}).get('risk_context') or {}).get('execution_value')
        if value is not None:
            return value['expected_net_dollars']
        if max_limit is None:
            max_limit = self._max_queued_limit()
        limit = opportunity.pinnacle_limit or 0.0
        if self.limit_rank_weight <= 0 or max_limit <= 0:
            return opportunity.total_score
        return opportunity.total_score + self.limit_rank_weight * limit / max_limit

    def _max_queued_limit(self) -> float:
        return max((o.pinnacle_limit or 0.0 for o in self.opportunities), default=0.0)

    def _sort_by_rank(self):
        """Order by rank_score, highest first; ties keep insertion order."""
        max_limit = self._max_queued_limit()
        self.opportunities.sort(key=lambda o: self.rank_score(o, max_limit), reverse=True)

    def expire_opportunities(self, reason: str = "expired") -> None:
        cutoff = self.clock.time() - self.opportunity_ttl
        self._drop_opportunities(lambda opportunity: opportunity.timestamp < cutoff, reason)

    def discard_opportunities(self, reason: str) -> None:
        removed, self.opportunities = self.opportunities, []
        self._notify_drops(removed, reason)

    def _drop_opportunities(self, matches: Callable[[Opportunity], bool], reason: str) -> None:
        kept, removed = [], []
        for opportunity in self.opportunities:
            (removed if matches(opportunity) else kept).append(opportunity)
        self.opportunities = kept
        self._notify_drops(removed, reason)

    def _notify_drops(self, removed: List[Opportunity], reason: str) -> None:
        if self.on_drop is not None:
            for opportunity in removed:
                self.on_drop(opportunity, reason)
    
    def should_execute(self, opportunity: Opportunity) -> bool:
        """
        Determine if opportunity should be executed.
        
        Args:
            opportunity: Opportunity to evaluate
            
        Returns:
            True if should execute
        """
        # Check if stale
        if opportunity.is_stale(self.opportunity_ttl):
            logger.debug(f"Opportunity {opportunity.ticker} is stale")
            return False
        
        # Check minimum score
        if opportunity.total_score < self.min_total_score:
            logger.debug(
                f"Opportunity {opportunity.ticker} score too low: "
                f"{opportunity.total_score:.2f} < {self.min_total_score:.2f}"
            )
            return False
        
        return True
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get scorer statistics."""
        if not self.opportunities:
            return {
                'total_opportunities': 0,
                'avg_score': 0.0,
                'avg_edge': 0.0,
                'avg_ev': 0.0
            }
        
        return {
            'total_opportunities': len(self.opportunities),
            'avg_score': sum(o.total_score for o in self.opportunities) / len(self.opportunities),
            'avg_edge': sum(o.edge for o in self.opportunities) / len(self.opportunities),
            'avg_ev': sum(o.expected_value for o in self.opportunities) / len(self.opportunities),
            'best_score': self.opportunities[0].total_score if self.opportunities else 0.0,
            'best_edge': max((o.edge for o in self.opportunities), default=0.0)
        }
