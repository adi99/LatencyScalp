"""
Market Matcher - Stage 3 of Market Mapping Pipeline

Three-tier matching cascade:
- Tier 1: Direct lookup via TEAM_ALIASES (fast path, <1ms)
- Tier 2: Fuzzy matching with RapidFuzz (<5ms)
- Tier 3: Async MVE API lookup (background, doesn't block)
"""

import asyncio
import re
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
from rapidfuzz import process, fuzz

from src.utils.logger import get_logger
from .market_index import StaleCloseTimeError
from .team_aliases import get_team_code, ALIASES_BY_SPORT
from .individual_sports import (
    series_matches_sport,
    supports_title_participant_matching,
    normalize_person_name,
    participant_cache_code,
)

# Graceful import handling for ticker_utils
try:
    from .ticker_utils import (
        extract_team_codes_from_event_ticker,
        extract_ticker_suffix,
        parse_event_start_time_et,
    )
    TICKER_UTILS_AVAILABLE = True
except ImportError as e:
    TICKER_UTILS_AVAILABLE = False
    _ticker_utils_import_error = str(e)
    # Define stub functions that will raise informative errors
    def extract_team_codes_from_event_ticker(*args, **kwargs):
        raise RuntimeError(
            f"ticker_utils module not available: {_ticker_utils_import_error}. "
            "Tier 2 fuzzy matching will be disabled."
        )
    
    def extract_ticker_suffix(*args, **kwargs):
        raise RuntimeError(
            f"ticker_utils module not available: {_ticker_utils_import_error}. "
            "Team validation will be disabled."
        )

logger = get_logger(__name__)


class MatchResult:
    """
    Result of a matching operation.
    
    **IMPORTANT: Tier vs Confidence Semantics**
    
    - **Tier**: Indicates the MATCHING METHOD used (1=direct lookup, 2=fuzzy, 3=API)
      - Tier 1: Direct TEAM_ALIASES lookup (fast, deterministic)
      - Tier 2: Fuzzy title matching (slower, probabilistic)
      - Tier 3: MVE API lookup (slowest, external dependency)
    
    - **Confidence**: Indicates the QUALITY of the match (high/medium/low)
      - High: Strong evidence (exact match, high fuzzy score, validated team codes)
      - Medium: Moderate evidence (lower fuzzy score, some ambiguity)
      - Low: Weak evidence (ambiguous, needs manual review)
    
    **These are INDEPENDENT attributes:**
    - Tier 1 can have high confidence (typical case)
    - Tier 2 can have high OR medium confidence (depends on fuzzy score)
    - A lower tier doesn't necessarily mean lower confidence
    
    **Example:**
    - Tier 1 + High Confidence: Direct alias match with validated team codes
    - Tier 2 + High Confidence: Fuzzy match with score >= 85 and validated team codes
    - Tier 2 + Medium Confidence: Fuzzy match with score 70-84
    """
    
    def __init__(
        self,
        tickers: List[str],
        confidence: str,
        tier: int,
        event_ticker: Optional[str] = None,
        score: Optional[float] = None,
        metadata: Optional[Dict] = None
    ):
        """
        Initialize match result.
        
        Args:
            tickers: List of matched Kalshi market tickers
            confidence: "high", "medium", or "low"
            tier: Matching tier used (1, 2, or 3)
            event_ticker: Kalshi event ticker
            score: Fuzzy match score (for Tier 2)
        """
        self.tickers = tickers
        self.confidence = confidence
        self.tier = tier
        self.event_ticker = event_ticker
        self.score = score
        self.metadata = metadata or {}
    
    def __repr__(self):
        return (
            f"MatchResult(tickers={self.tickers}, confidence={self.confidence}, "
            f"tier={self.tier}, score={self.score})"
        )


class MarketMatcher:
    """
    Match normalized Pinnacle events to Kalshi market tickers.
    
    Uses a three-tier cascade for speed and reliability:
    1. Direct TEAM_ALIASES lookup (80-90% hit rate, <1ms)
    2. Fuzzy title matching (catches variations, <5ms)
    3. Async MVE API lookup (background, for MVE markets)
    """
    
    def __init__(
        self,
        market_index,
        fuzzy_high_threshold: int = 85,
        fuzzy_medium_threshold: int = 70,
        market_freshness_buffer_seconds: int = 60,
        max_unmapped_events: int = 100,
        allow_tier1_ambiguous_ordering_match: bool = False,
    ):
        """
        Initialize the matcher.
        
        Args:
            market_index: KalshiMarketIndex instance (from Stage 1)
            fuzzy_high_threshold: Score >= this is high confidence (default: 85)
            fuzzy_medium_threshold: Score >= this is medium confidence (default: 70)
            market_freshness_buffer_seconds: Reject markets closing within this many seconds (default: 60)
            max_unmapped_events: Maximum unmapped events to track (default: 100, prevents memory leak)
        """
        self.market_index = market_index
        self.fuzzy_high_threshold = fuzzy_high_threshold
        self.fuzzy_medium_threshold = fuzzy_medium_threshold
        self.market_freshness_buffer_seconds = market_freshness_buffer_seconds
        self.max_unmapped_events = max_unmapped_events
        self.allow_tier1_ambiguous_ordering_match = allow_tier1_ambiguous_ordering_match
        
        # Circuit breaker for Tier 2 fuzzy matching
        self._tier2_timeout_seconds = 5.0  # Max time for fuzzy match
        self._tier2_consecutive_failures = 0
        self._tier2_max_consecutive_failures = 10
        self._tier2_circuit_open = False
        self._tier2_circuit_lock = asyncio.Lock()
        
        # Thread-safe statistics using asyncio.Lock
        self._stats_lock = asyncio.Lock()
        self.stats = {
            "total_attempts": 0,
            "tier1_hits": 0,
            "tier2_hits": 0,
            "tier3_hits": 0,
            "no_match": 0,
            "high_confidence": 0,
            "medium_confidence": 0,
            "low_confidence": 0
        }
        
        # Unmapped events log (for manual review) with memory management
        self._unmapped_lock = asyncio.Lock()
        self.unmapped_events: List[Dict] = []
        
        # Check if ticker_utils is available
        if not TICKER_UTILS_AVAILABLE:
            logger.error(
                f"ticker_utils module not available: {_ticker_utils_import_error}. "
                "Tier 2 fuzzy matching and team validation will be degraded."
            )
        
        logger.info(
            f"Initialized matcher with fuzzy thresholds: "
            f"high>={fuzzy_high_threshold}, medium>={fuzzy_medium_threshold}, "
            f"market_freshness_buffer={market_freshness_buffer_seconds}s"
        )
    
    async def match(self, normalized_event: Dict) -> Optional[MatchResult]:
        """
        Match a normalized Pinnacle event to Kalshi tickers.
        
        Tries tiers in order: 1 → 2 → 3
        
        Args:
            normalized_event: Output from Stage 2 (normalizer)
            
        Returns:
            MatchResult or None if no match found
        """
        async with self._stats_lock:
            self.stats["total_attempts"] += 1
        
        sport = normalized_event["sport"]
        home_cleaned = normalized_event["home_name_cleaned"]
        away_cleaned = normalized_event["away_name_cleaned"]
        game_date_et = normalized_event["game_date_et"]
        game_number = normalized_event.get("game_number", 1)
        event_id = normalized_event["event_id"]
        
        # Tier 1: Direct TEAM_ALIASES lookup
        result = self._tier1_direct_lookup(
            sport,
            home_cleaned,
            away_cleaned,
            game_date_et,
            game_number,
            pinnacle_starts_utc=normalized_event.get("starts_utc"),
        )
        
        if result:
            # Validate markets are not closing soon (staleness check)
            result = self._validate_market_freshness(result, event_id)
            
            if result:
                async with self._stats_lock:
                    self.stats["tier1_hits"] += 1
                    if result.confidence == "high":
                        self.stats["high_confidence"] += 1
                    else:
                        self.stats["medium_confidence"] += 1
                logger.debug(
                    f"Tier 1 match for event {event_id}: {home_cleaned} vs {away_cleaned} "
                    f"→ {len(result.tickers)} tickers"
                )
                return result
        
        # Tier 2: Fuzzy title matching (with circuit breaker)
        async with self._tier2_circuit_lock:
            tier2_circuit_open = self._tier2_circuit_open

        if tier2_circuit_open:
            logger.warning(
                f"Tier 2 circuit breaker OPEN (too many failures), skipping fuzzy match for event {event_id}"
            )
            result = None
        else:
            try:
                # Apply timeout to prevent blocking
                result = await asyncio.wait_for(
                    asyncio.to_thread(
                        self._tier2_fuzzy_match,
                        sport, home_cleaned, away_cleaned, game_date_et, event_id, game_number
                    ),
                    timeout=self._tier2_timeout_seconds
                )

                async with self._tier2_circuit_lock:
                    self._tier2_consecutive_failures = 0

            except asyncio.TimeoutError:
                logger.error(
                    f"Tier 2 fuzzy match TIMEOUT ({self._tier2_timeout_seconds}s) for event {event_id}"
                )
                result = None
                async with self._tier2_circuit_lock:
                    self._tier2_consecutive_failures += 1
                    if self._tier2_consecutive_failures >= self._tier2_max_consecutive_failures:
                        self._tier2_circuit_open = True
                        logger.critical(
                            f"Tier 2 circuit breaker OPENED after "
                            f"{self._tier2_consecutive_failures} consecutive failures. "
                            "Fuzzy matching is now disabled to prevent performance degradation."
                        )

            except Exception as e:
                logger.error(
                    f"Tier 2 fuzzy match ERROR for event {event_id}: {e}",
                    exc_info=True
                )
                result = None
                async with self._tier2_circuit_lock:
                    self._tier2_consecutive_failures += 1
                    if self._tier2_consecutive_failures >= self._tier2_max_consecutive_failures:
                        self._tier2_circuit_open = True
                        logger.critical(
                            f"Tier 2 circuit breaker OPENED after "
                            f"{self._tier2_consecutive_failures} consecutive failures. "
                            "Fuzzy matching is now disabled to prevent performance degradation."
                        )
        
        if result:
            # Validate markets are not closing soon
            result = self._validate_market_freshness(result, event_id)
            
            if result:
                async with self._stats_lock:
                    self.stats["tier2_hits"] += 1
                    if result.confidence == "high":
                        self.stats["high_confidence"] += 1
                    else:
                        self.stats["medium_confidence"] += 1
                
                logger.debug(
                    f"Tier 2 match for event {event_id}: score={result.score:.1f}, "
                    f"confidence={result.confidence}"
                )
                return result
        
        # Tier 3: Async MVE API lookup (TODO: implement when needed)
        # For now, just log as unmapped
        
        # No match found
        async with self._stats_lock:
            self.stats["no_match"] += 1
        await self._log_unmapped_event(normalized_event)
        
        logger.debug(
            f"No match for event {event_id}: {sport} {home_cleaned} vs {away_cleaned} "
            f"on {game_date_et}"
        )
        
        return None
    
    def _tier1_direct_lookup(
        self,
        sport: str,
        home_cleaned: str,
        away_cleaned: str,
        game_date_et: str,
        game_number: int = 1,
        pinnacle_starts_utc: Optional[datetime] = None,
    ) -> Optional[MatchResult]:
        """
        Tier 1: Direct lookup using TEAM_ALIASES.
        
        This is the fast path - O(1) dictionary lookups.
        
        REFACTORED: Maps based on team identity with deterministic ordering preference.
        
        Strategy:
        1. Get team codes for BOTH Pinnacle teams (regardless of home/away)
        2. Try BOTH possible orderings in Kalshi's index
        3. **CRITICAL**: If both orderings return results, validate they're the same game
        4. Prefer the ordering that matches Kalshi's convention (AWAY-HOME)
        5. Validate the match by checking team codes in the returned tickers
        6. Log which ordering was used for debugging
        
        This handles cases where Pinnacle and Kalshi disagree on home/away designation
        (e.g., neutral site games, international games).
        
        Args:
            sport: Kalshi series ticker (e.g., "KXNBA")
            home_cleaned: Cleaned home team name (from Pinnacle's "home" field)
            away_cleaned: Cleaned away team name (from Pinnacle's "away" field)
            game_date_et: Game date in ET (YYYY-MM-DD)
            
        Returns:
            MatchResult or None
        """
        # Look up team codes for BOTH teams (identity-based, not position-based)
        pinnacle_home_code = get_team_code(home_cleaned, sport)
        pinnacle_away_code = get_team_code(away_cleaned, sport)
        
        if not pinnacle_home_code or not pinnacle_away_code:
            # One or both teams not in aliases
            return None
        
        # Create a set of expected team codes for validation
        expected_teams = {pinnacle_home_code, pinnacle_away_code}
        
        # ========== TRY BOTH ORDERINGS ==========
        # CRITICAL: We must try both orderings because Pinnacle and Kalshi
        # may disagree on home/away designation (neutral sites, etc.)
        
        # Ordering 1: Pinnacle away, Pinnacle home (matches Kalshi's AWAY-HOME convention)
        tickers_order1 = self.market_index.lookup_by_composite_key(
            sport, pinnacle_away_code, pinnacle_home_code, game_date_et, game_number
        )
        
        # Ordering 2: Pinnacle home, Pinnacle away (handles convention differences)
        tickers_order2 = self.market_index.lookup_by_composite_key(
            sport, pinnacle_home_code, pinnacle_away_code, game_date_et, game_number
        )
        
        # ========== VALIDATE RESULTS ==========
        
        # Validate ordering 1
        valid_order1 = False
        if tickers_order1:
            valid_order1 = self._validate_ticker_teams(tickers_order1, expected_teams)
            if not valid_order1:
                logger.debug(
                    f"Ordering 1 ({pinnacle_away_code} at {pinnacle_home_code}) "
                    f"returned tickers but validation failed: {tickers_order1[:2]}"
                )
        
        # Validate ordering 2
        valid_order2 = False
        if tickers_order2:
            valid_order2 = self._validate_ticker_teams(tickers_order2, expected_teams)
            if not valid_order2:
                logger.debug(
                    f"Ordering 2 ({pinnacle_home_code} at {pinnacle_away_code}) "
                    f"returned tickers but validation failed: {tickers_order2[:2]}"
                )
        
        # ========== HANDLE AMBIGUOUS RESULTS ==========
        # CRITICAL: If both orderings return valid results, we need to determine
        # if they're the same game or different games
        
        if valid_order1 and valid_order2:
            # Both orderings returned valid results - check if they're the same game
            event_ticker_1 = None
            event_ticker_2 = None
            
            # Safely extract event tickers with null checks
            if tickers_order1:
                metadata1 = self.market_index.get_market_metadata(tickers_order1[0])
                if metadata1:
                    event_ticker_1 = metadata1.get("event_ticker")
                else:
                    logger.warning(
                        f"No metadata found for ticker {tickers_order1[0]} in ordering 1"
                    )
            
            if tickers_order2:
                metadata2 = self.market_index.get_market_metadata(tickers_order2[0])
                if metadata2:
                    event_ticker_2 = metadata2.get("event_ticker")
                else:
                    logger.warning(
                        f"No metadata found for ticker {tickers_order2[0]} in ordering 2"
                    )
            
            # If we couldn't get event tickers for comparison, reject the match
            if not event_ticker_1 or not event_ticker_2:
                logger.error(
                    f"Cannot compare orderings for {pinnacle_away_code} vs {pinnacle_home_code}: "
                    f"missing event ticker metadata. Rejecting match."
                )
                return None
            
            if event_ticker_1 == event_ticker_2:
                # Same game - both orderings point to the same event
                # This is expected for neutral site games or when index has both orderings
                logger.debug(
                    f"Both orderings returned same game: {event_ticker_1}. "
                    f"Using ordering 1 (Kalshi convention: {pinnacle_away_code} at {pinnacle_home_code})"
                )
                
                # Prefer ordering 1 (Kalshi's AWAY-HOME convention)
                return MatchResult(
                    tickers=tickers_order1,
                    confidence="high",
                    tier=1,
                    event_ticker=event_ticker_1
                )
            else:
                resolved = self._resolve_ambiguous_tier1_orderings(
                    tickers_order1=tickers_order1,
                    tickers_order2=tickers_order2,
                    event_ticker_1=event_ticker_1,
                    event_ticker_2=event_ticker_2,
                    pinnacle_away_code=pinnacle_away_code,
                    pinnacle_home_code=pinnacle_home_code,
                    pinnacle_starts_utc=pinnacle_starts_utc,
                )
                if resolved is not None:
                    return resolved

                logger.error(
                    f"REJECTED: Ambiguous Tier 1 match - both orderings returned different games. "
                    f"Ordering 1 ({pinnacle_away_code} at {pinnacle_home_code}): {event_ticker_1}. "
                    f"Ordering 2 ({pinnacle_home_code} at {pinnacle_away_code}): {event_ticker_2}. "
                    f"Require explicit game_number, start-time alignment, Tier 2 match, or "
                    f"ALLOW_TIER1_AMBIGUOUS_ORDERING_MATCH=true."
                )
                return None
        
        # ========== DETERMINISTIC ORDERING PREFERENCE ==========
        # Only one ordering returned valid results (or neither)
        
        if valid_order1:
            # Ordering 1 (AWAY-HOME) is valid - use it
            metadata = self.market_index.get_market_metadata(tickers_order1[0])
            if not metadata:
                logger.error(
                    f"No metadata found for ticker {tickers_order1[0]} in ordering 1. "
                    f"Cannot complete match."
                )
                return None
            
            event_ticker = metadata.get("event_ticker")
            if not event_ticker:
                logger.error(
                    f"Metadata for {tickers_order1[0]} missing event_ticker field"
                )
                return None
            
            logger.debug(
                f"Tier 1 match (ordering 1): {pinnacle_away_code} at {pinnacle_home_code} → {event_ticker}"
            )
            
            return MatchResult(
                tickers=tickers_order1,
                confidence="high",
                tier=1,
                event_ticker=event_ticker
            )
        
        if valid_order2:
            # Ordering 2 (HOME-AWAY) is valid - use it
            metadata = self.market_index.get_market_metadata(tickers_order2[0])
            if not metadata:
                logger.error(
                    f"No metadata found for ticker {tickers_order2[0]} in ordering 2. "
                    f"Cannot complete match."
                )
                return None
            
            event_ticker = metadata.get("event_ticker")
            if not event_ticker:
                logger.error(
                    f"Metadata for {tickers_order2[0]} missing event_ticker field"
                )
                return None
            
            logger.debug(
                f"Tier 1 match (ordering 2): {pinnacle_home_code} at {pinnacle_away_code} → {event_ticker}"
            )
            
            return MatchResult(
                tickers=tickers_order2,
                confidence="high",
                tier=1,
                event_ticker=event_ticker
            )
        
        # No valid match found with either ordering
        logger.debug(
            f"No Tier 1 match for {pinnacle_away_code} vs {pinnacle_home_code} on {game_date_et}"
        )
        return None
    
    def _validate_ticker_teams(
        self,
        tickers: List[str],
        expected_teams: set
    ) -> bool:
        """
        Validate that market tickers are for the expected teams.
        
        This prevents false positives where the composite key lookup returns
        markets for different teams (e.g., same date, wrong teams).
        
        Args:
            tickers: List of market tickers to validate
            expected_teams: Set of expected team codes
            
        Returns:
            True if tickers match expected teams, False otherwise
        """
        if not tickers:
            return False
        
        # Graceful degradation if ticker_utils not available
        if not TICKER_UTILS_AVAILABLE:
            logger.error(
                "ticker_utils not available, rejecting team validation. "
                "Tier 1 matches are blocked until ticker parsing is restored."
            )
            return False
        
        # Extract team codes from ticker suffixes
        found_teams = set()
        for ticker in tickers:
            try:
                suffix = extract_ticker_suffix(ticker)
                if suffix:
                    found_teams.add(suffix)
            except Exception as e:
                logger.error(f"Error extracting suffix from {ticker}: {e}")
                continue
        
        # Check if found teams match expected teams
        if found_teams != expected_teams:
            logger.debug(
                f"Team validation failed: expected {expected_teams}, found {found_teams}"
            )
            return False
        
        return True

    def _resolve_ambiguous_tier1_orderings(
        self,
        *,
        tickers_order1: List[str],
        tickers_order2: List[str],
        event_ticker_1: str,
        event_ticker_2: str,
        pinnacle_away_code: str,
        pinnacle_home_code: str,
        pinnacle_starts_utc: Optional[datetime],
    ) -> Optional[MatchResult]:
        """Resolve same-day doubleheaders before falling back to rejection or guessing."""
        start_time_match = self._pick_tier1_ordering_by_start_time(
            pinnacle_starts_utc=pinnacle_starts_utc,
            candidates=(
                (tickers_order1, event_ticker_1),
                (tickers_order2, event_ticker_2),
            ),
        )
        if start_time_match is not None:
            tickers, event_ticker, method = start_time_match
            logger.info(
                "Resolved ambiguous Tier 1 doubleheader by %s: %s "
                "(%s at %s)",
                method,
                event_ticker,
                pinnacle_away_code,
                pinnacle_home_code,
            )
            return MatchResult(
                tickers=tickers,
                confidence="high",
                tier=1,
                event_ticker=event_ticker,
            )

        if not self.allow_tier1_ambiguous_ordering_match:
            return None

        return self._guess_ambiguous_tier1_ordering(
            tickers_order1=tickers_order1,
            tickers_order2=tickers_order2,
            event_ticker_1=event_ticker_1,
            event_ticker_2=event_ticker_2,
            pinnacle_away_code=pinnacle_away_code,
            pinnacle_home_code=pinnacle_home_code,
        )

    def _pick_tier1_ordering_by_start_time(
        self,
        *,
        pinnacle_starts_utc: Optional[datetime],
        candidates: Tuple[Tuple[List[str], str], Tuple[List[str], str]],
        max_delta_seconds: float = 5400.0,
        min_margin_seconds: float = 1800.0,
    ) -> Optional[Tuple[List[str], str, str]]:
        """Pick the candidate event whose start time best matches Pinnacle."""
        if pinnacle_starts_utc is None:
            return None

        if pinnacle_starts_utc.tzinfo is None:
            pinnacle_starts_utc = pinnacle_starts_utc.replace(tzinfo=timezone.utc)

        from .ticker_utils import ET

        pinnacle_et = pinnacle_starts_utc.astimezone(ET)
        scored: List[Tuple[float, List[str], str, str]] = []

        for tickers, event_ticker in candidates:
            if not tickers:
                continue

            start_et = parse_event_start_time_et(event_ticker)
            if start_et is not None:
                delta = abs((start_et - pinnacle_et).total_seconds())
                scored.append((delta, tickers, event_ticker, "ticker_start_time"))
                continue

            metadata = self.market_index.get_market_metadata(tickers[0]) or {}
            close_time_utc = metadata.get("close_time_utc")
            if close_time_utc is not None:
                close_et = close_time_utc.astimezone(ET)
                delta = abs((close_et - pinnacle_et).total_seconds())
                scored.append((delta, tickers, event_ticker, "close_time"))

        if len(scored) < 2:
            return None

        scored.sort(key=lambda item: item[0])
        best_delta, best_tickers, best_event, method = scored[0]
        second_delta = scored[1][0]

        if best_delta > max_delta_seconds:
            return None
        if (second_delta - best_delta) < min_margin_seconds:
            return None

        return best_tickers, best_event, method

    def _guess_ambiguous_tier1_ordering(
        self,
        *,
        tickers_order1: List[str],
        tickers_order2: List[str],
        event_ticker_1: str,
        event_ticker_2: str,
        pinnacle_away_code: str,
        pinnacle_home_code: str,
    ) -> MatchResult:
        """Legacy fallback: prefer the ordering with more markets."""
        num_markets_1 = len(tickers_order1)
        num_markets_2 = len(tickers_order2)

        if num_markets_2 > num_markets_1:
            preferred_tickers = tickers_order2
            preferred_event = event_ticker_2
            preference = "ordering 2 (more markets)"
        else:
            preferred_tickers = tickers_order1
            preferred_event = event_ticker_1
            preference = (
                "ordering 1 (more markets)"
                if num_markets_1 > num_markets_2
                else "ordering 1 (Kalshi convention)"
            )

        logger.warning(
            "Ambiguous Tier 1 match: both orderings returned different games. "
            "Ordering 1 (%s at %s): %s (%s markets). "
            "Ordering 2 (%s at %s): %s (%s markets). "
            "Preferring %s with medium confidence.",
            pinnacle_away_code,
            pinnacle_home_code,
            event_ticker_1,
            num_markets_1,
            pinnacle_home_code,
            pinnacle_away_code,
            event_ticker_2,
            num_markets_2,
            preference,
        )
        return MatchResult(
            tickers=preferred_tickers,
            confidence="medium",
            tier=1,
            event_ticker=preferred_event,
        )

    def _metadata_matches_game_context(
        self,
        metadata: Dict,
        sport: str,
        game_date_et: str,
        game_number: int,
    ) -> bool:
        """Return True when market metadata matches sport, date, and game number."""
        if not metadata:
            return False
        if not series_matches_sport(sport, metadata.get("series_ticker")):
            return False
        if metadata.get("game_date_et") != game_date_et:
            return False
        if metadata.get("game_number", 1) != game_number:
            return False
        return True
    
    def _tier2_fuzzy_match(
        self,
        sport: str,
        home_cleaned: str,
        away_cleaned: str,
        game_date_et: str,
        event_id: str,
        game_number: int = 1,
    ) -> Optional[MatchResult]:
        """
        Tier 2: Fuzzy title matching using RapidFuzz.
        
        Constructs a query string and fuzzy matches against Kalshi market titles.
        
        **ENHANCED**: Strengthened validation to prevent false positives:
        - Minimum score of 85 for high confidence
        - Minimum score of 70 for medium confidence
        - Validates team names appear in title (word boundaries)
        - **NEW**: Validates team codes match expected teams
        - **NEW**: Prevents same-city team confusion (Lakers/Clippers, etc.)
        
        Args:
            sport: Kalshi series ticker
            home_cleaned: Cleaned home team name
            away_cleaned: Cleaned away team name
            game_date_et: Game date in ET
            event_id: Pinnacle event ID (for logging)
            game_number: Game number for doubleheaders (1 or 2)
            
        Returns:
            MatchResult or None
        """
        # Get title list from market index, then constrain candidates to the
        # same sport/date before fuzzy scoring. Team-code validation alone is
        # insufficient for repeated matchups on different dates.
        title_list = self.market_index.get_title_list()
        
        if not title_list:
            return None

        has_team_aliases = bool(
            get_team_code(home_cleaned, sport) and get_team_code(away_cleaned, sport)
        )

        if supports_title_participant_matching(sport) and not has_team_aliases:
            participant_result = self._participant_title_match(
                title_list,
                sport,
                home_cleaned,
                away_cleaned,
                game_date_et,
                event_id,
                game_number,
            )
            if participant_result:
                return participant_result

        candidate_entries = []
        for title, ticker in title_list:
            metadata = self.market_index.get_market_metadata(ticker)
            if not metadata:
                continue

            if not self._metadata_matches_game_context(
                metadata, sport, game_date_et, game_number
            ):
                continue

            candidate_entries.append((title, ticker, metadata))

        if not candidate_entries:
            logger.debug(
                f"No Tier 2 fuzzy candidates for event {event_id}: "
                f"sport={sport}, date={game_date_et}, game_number={game_number}"
            )
            return None
        
        # Construct query string
        # Format: "away vs home sport" (matches "Away at Home" notation)
        query = f"{away_cleaned} vs {home_cleaned} {sport}"
        
        # Extract just the titles for fuzzy matching
        titles = [title for title, _ticker, _metadata in candidate_entries]
        
        # Fuzzy match using token_set_ratio
        # This scorer is robust to word order and extra words
        result = process.extractOne(
            query,
            titles,
            scorer=fuzz.token_set_ratio
        )
        
        if not result:
            return None
        
        matched_title, score, _ = result
        
        # Check confidence threshold
        if score < self.fuzzy_medium_threshold:
            # Score too low, reject
            logger.debug(
                f"Fuzzy match score too low for event {event_id}: "
                f"{score:.1f} < {self.fuzzy_medium_threshold}"
            )
            return None
        
        # Find the ticker for this title within the already-filtered candidate set.
        matched_entry = next(
            (
                (ticker, metadata)
                for title, ticker, metadata in candidate_entries
                if title == matched_title
            ),
            None
        )
        
        if not matched_entry:
            return None
        
        matched_ticker, metadata = matched_entry

        # Defensive assertion: the chosen candidate must still match the
        # normalized sport/date even if the title list changes concurrently.
        if not self._metadata_matches_game_context(
            metadata, sport, game_date_et, game_number
        ):
            logger.warning(
                f"Fuzzy match rejected for event {event_id}: metadata mismatch. "
                f"Expected sport={sport}, date={game_date_et}, game_number={game_number}; "
                f"got sport={metadata.get('series_ticker')}, "
                f"date={metadata.get('game_date_et')}, "
                f"game_number={metadata.get('game_number', 1)}"
            )
            return None
        
        event_ticker = metadata["event_ticker"]
        
        # ========== ENHANCED VALIDATION: Team Code Verification ==========
        # This prevents false positives from same-city teams or similar names
        
        # Step 1: Extract team codes from matched Kalshi event ticker
        # Get all markets for this event to help with parsing
        all_tickers = self.market_index.lookup_by_event_ticker(event_ticker)
        
        result = extract_team_codes_from_event_ticker(
            event_ticker,
            market_tickers=all_tickers
        )
        
        kalshi_away_code = result.away_code
        kalshi_home_code = result.home_code
        extraction_confidence = result.confidence
        
        if not kalshi_away_code or not kalshi_home_code:
            logger.warning(
                f"Fuzzy match rejected for event {event_id}: "
                f"Could not extract team codes from Kalshi ticker {event_ticker}"
            )
            return None
        
        # ENHANCED: Reject low-confidence team code extractions
        # For Tier 2 fuzzy matching, we need high-quality team code extraction
        # to avoid false positives (e.g., same-city teams like Lakers/Clippers)
        MIN_EXTRACTION_CONFIDENCE = 0.70  # CONFIDENCE_MEDIUM threshold
        
        if extraction_confidence < MIN_EXTRACTION_CONFIDENCE:
            logger.warning(
                f"Fuzzy match rejected for event {event_id}: "
                f"Team code extraction confidence too low ({extraction_confidence:.2f} < {MIN_EXTRACTION_CONFIDENCE}). "
                f"Method: {result.method}, Details: {result.details}"
            )
            return None
        
        logger.debug(
            f"Team code extraction for {event_ticker}: "
            f"away={kalshi_away_code}, home={kalshi_home_code}, "
            f"confidence={extraction_confidence:.2f}, method={result.method}"
        )
        
        # Step 2: Get expected team codes from Pinnacle team names
        pinnacle_home_code = get_team_code(home_cleaned, sport)
        pinnacle_away_code = get_team_code(away_cleaned, sport)
        
        if not pinnacle_home_code or not pinnacle_away_code:
            # CRITICAL: Reject if we can't get team codes from Pinnacle
            # The old fallback to name validation was too weak and caused false positives
            # (e.g., "Lakers" matching both "LA Lakers" and "Los Angeles Lakers")
            logger.warning(
                f"Fuzzy match rejected for event {event_id}: "
                f"Could not get Pinnacle team codes for {away_cleaned} vs {home_cleaned}. "
                f"Team code validation is mandatory for Tier 2 to prevent false positives. "
                f"Query: '{query}', Matched: '{matched_title}', Score: {score:.1f}"
            )
            return None
        
        # Step 3: Verify team codes match (with both possible orderings)
        # Kalshi uses AWAY-HOME order, but Pinnacle might differ
        
        codes_match_order1 = (
            kalshi_away_code == pinnacle_away_code and
            kalshi_home_code == pinnacle_home_code
        )
        
        codes_match_order2 = (
            kalshi_away_code == pinnacle_home_code and
            kalshi_home_code == pinnacle_away_code
        )
        
        if not (codes_match_order1 or codes_match_order2):
            logger.warning(
                f"Fuzzy match rejected for event {event_id}: "
                f"team code mismatch. "
                f"Expected: {pinnacle_away_code} vs {pinnacle_home_code}, "
                f"Got: {kalshi_away_code} vs {kalshi_home_code} "
                f"(from {event_ticker}). "
                f"Query: '{query}', Matched: '{matched_title}', Score: {score:.1f}"
            )
            return None
        
        logger.debug(
            f"Team codes verified for fuzzy match: "
            f"Pinnacle ({pinnacle_away_code} vs {pinnacle_home_code}) "
            f"matches Kalshi ({kalshi_away_code} vs {kalshi_home_code})"
        )
        
        # Determine confidence
        if score >= self.fuzzy_high_threshold:
            confidence = "high"
        else:
            confidence = "medium"
            # Log medium confidence matches at warning level for visibility
            logger.warning(
                f"Medium confidence fuzzy match (score={score:.1f}): "
                f"{query} → {matched_title}"
            )
        
        return MatchResult(
            tickers=all_tickers,
            confidence=confidence,
            tier=2,
            event_ticker=event_ticker,
            score=score
        )

    def _participant_title_match(
        self,
        title_list: List[Tuple[str, str]],
        sport: str,
        home_cleaned: str,
        away_cleaned: str,
        game_date_et: str,
        event_id: str,
        game_number: int = 1,
    ) -> Optional[MatchResult]:
        """
        Match dynamic participants by names rather than static team aliases.

        Some Kalshi sports markets use event-specific participant suffixes and
        many series per sport family. Pinnodds only provides the two side names
        in home/away fields, so this path requires both names to appear in the
        same Kalshi event and then maps each binary ticker to the participant
        named as the YES outcome in the market title/ticker.
        """
        candidate_entries = []

        for title, ticker in title_list:
            metadata = self.market_index.get_market_metadata(ticker)
            if not metadata:
                continue

            if not self._metadata_matches_game_context(
                metadata, sport, game_date_et, game_number
            ):
                continue

            candidate_entries.append((title, ticker, metadata))

        if not candidate_entries:
            logger.debug(
                f"No participant-title fuzzy candidates for event {event_id}: "
                f"sport={sport}, date={game_date_et}, game_number={game_number}"
            )
            return None

        events: Dict[str, List[Tuple[str, str, Dict]]] = {}
        for title, ticker, metadata in candidate_entries:
            event_ticker = metadata.get("event_ticker")
            if event_ticker:
                events.setdefault(event_ticker, []).append((title, ticker, metadata))

        query = f"{away_cleaned} vs {home_cleaned}"
        scored_events = []

        for event_ticker, entries in events.items():
            event_text = " ".join(
                [event_ticker] + [
                    f"{title} {ticker} {metadata.get('title', '')}"
                    for title, ticker, metadata in entries
                ]
            )
            home_score = self._person_text_score(home_cleaned, event_text)
            away_score = self._person_text_score(away_cleaned, event_text)
            query_score = fuzz.token_set_ratio(
                normalize_person_name(query),
                normalize_person_name(event_text)
            )

            both_players_score = min(home_score, away_score)
            combined_score = (both_players_score * 0.75) + (query_score * 0.25)

            if both_players_score >= 72 and query_score >= 60:
                scored_events.append(
                    (
                        combined_score,
                        home_score,
                        away_score,
                        query_score,
                        event_ticker,
                        entries,
                    )
                )

        if not scored_events:
            logger.debug(
                f"No participant-title match for event {event_id}: "
                f"{away_cleaned} vs {home_cleaned}"
            )
            return None

        scored_events.sort(key=lambda item: item[0], reverse=True)

        if len(scored_events) > 1:
            best = scored_events[0]
            second = scored_events[1]
            if best[0] - second[0] < 3:
                logger.warning(
                    f"Participant-title match rejected for event {event_id}: ambiguous candidates "
                    f"{best[4]} ({best[0]:.1f}) and {second[4]} ({second[0]:.1f})"
                )
                return None

        score, home_score, away_score, query_score, event_ticker, entries = scored_events[0]
        tickers = self.market_index.lookup_by_event_ticker(event_ticker)
        if not tickers:
            tickers = [ticker for _title, ticker, _metadata in entries]

        participant_assignments = self._assign_participant_tickers(
            sport,
            home_cleaned,
            away_cleaned,
            entries,
            tickers
        )

        if not participant_assignments:
            logger.warning(
                f"Participant-title match rejected for event {event_id}: could not assign "
                f"participant tickers for {home_cleaned} vs {away_cleaned} ({event_ticker})"
            )
            return None

        if score >= self.fuzzy_high_threshold:
            confidence = "high"
        else:
            confidence = "medium"

        logger.debug(
            f"Participant-title match for event {event_id}: {away_cleaned} vs {home_cleaned} "
            f"-> {event_ticker}, score={score:.1f}, "
            f"home_score={home_score:.1f}, away_score={away_score:.1f}, "
            f"query_score={query_score:.1f}"
        )

        return MatchResult(
            tickers=[
                assignment["ticker"]
                for role, assignment in participant_assignments.items()
                if role in {"home", "away", "draw"}
            ],
            confidence=confidence,
            tier=2,
            event_ticker=event_ticker,
            score=score,
            metadata={
                "match_type": "participant_title",
                "sport_family": sport,
                "participant_assignments": participant_assignments,
                "player_assignments": participant_assignments,
            }
        )

    def _assign_participant_tickers(
        self,
        sport: str,
        home_cleaned: str,
        away_cleaned: str,
        entries: List[Tuple[str, str, Dict]],
        event_tickers: List[str]
    ) -> Optional[Dict[str, Dict]]:
        """Resolve which Kalshi ticker corresponds to each Pinnodds participant."""
        ticker_entries = {}
        for title, ticker, metadata in entries:
            ticker_entries[ticker] = (title, metadata)

        for ticker in event_tickers:
            if ticker not in ticker_entries:
                metadata = self.market_index.get_market_metadata(ticker) or {}
                ticker_entries[ticker] = (metadata.get("title", ""), metadata)

        best_by_role: Dict[str, Tuple[float, str, str]] = {}

        for ticker, (title, metadata) in ticker_entries.items():
            title_target = self._extract_title_target(title)
            scoring_text = title_target or self._ticker_suffix_text(ticker)
            if not scoring_text:
                scoring_text = f"{title} {ticker} {metadata.get('event_ticker', '')}"

            home_score = self._person_text_score(home_cleaned, scoring_text)
            away_score = self._person_text_score(away_cleaned, scoring_text)

            if max(home_score, away_score) < 70:
                continue

            if abs(home_score - away_score) < 5:
                continue

            if home_score > away_score:
                role = "home"
                role_score = home_score
                matched_name = home_cleaned
            else:
                role = "away"
                role_score = away_score
                matched_name = away_cleaned

            current = best_by_role.get(role)
            if current is None or role_score > current[0]:
                best_by_role[role] = (role_score, ticker, matched_name)

        if "home" not in best_by_role or "away" not in best_by_role:
            return None

        if best_by_role["home"][1] == best_by_role["away"][1]:
            return None

        home_code = get_team_code(home_cleaned, sport) or participant_cache_code(home_cleaned)
        away_code = get_team_code(away_cleaned, sport) or participant_cache_code(away_cleaned)

        if not home_code or not away_code or home_code == away_code:
            return None

        assignments = {
            "home": {
                "ticker": best_by_role["home"][1],
                "score": best_by_role["home"][0],
                "matched_name": best_by_role["home"][2],
                "code": home_code,
            },
            "away": {
                "ticker": best_by_role["away"][1],
                "score": best_by_role["away"][0],
                "matched_name": best_by_role["away"][2],
                "code": away_code,
            },
        }

        draw_ticker = self._find_draw_ticker(ticker_entries)
        if draw_ticker:
            assignments["draw"] = {
                "ticker": draw_ticker,
                "score": 100.0,
                "matched_name": "draw",
                "code": "TIE",
            }

        return assignments

    @staticmethod
    def _find_draw_ticker(ticker_entries: Dict[str, Tuple[str, Dict]]) -> Optional[str]:
        """Find a draw/tie ticker in a 3-way event, if one exists."""
        for ticker, (title, _metadata) in ticker_entries.items():
            suffix = extract_ticker_suffix(ticker)
            if suffix == "TIE":
                return ticker

            normalized_title = normalize_person_name(title)
            if re.search(r"\b(draw|tie)\b", normalized_title):
                return ticker

        return None

    @staticmethod
    def _extract_title_target(title: str) -> str:
        """Extract the participant named as the YES outcome from common titles."""
        if not title:
            return ""

        patterns = (
            r"^\s*will\s+(.+?)\s+(?:win|beat|defeat)\b",
            r"^\s*if\s+(.+?)\s+wins?\b",
            r"^\s*(.+?)\s+to\s+win\b",
            r"^\s*(.+?)\s+moneyline\b",
        )

        for pattern in patterns:
            match = re.search(pattern, title, flags=re.IGNORECASE)
            if match:
                return normalize_person_name(match.group(1))

        return ""

    @staticmethod
    def _ticker_suffix_text(ticker: str) -> str:
        """Return the final ticker component, useful when title text is sparse."""
        if not ticker or "-" not in ticker:
            return ""
        return normalize_person_name(ticker.rsplit("-", 1)[-1])

    @staticmethod
    def _person_text_score(person_name: str, text: str) -> float:
        """Score how strongly a player name appears in a text blob."""
        person = normalize_person_name(person_name)
        haystack = normalize_person_name(text)

        if not person or not haystack:
            return 0.0

        scores = [
            fuzz.token_set_ratio(person, haystack),
            fuzz.partial_ratio(person, haystack),
        ]

        tokens = person.split()
        if tokens:
            surname = tokens[-1]
            if len(surname) >= 3:
                if re.search(rf"\b{re.escape(surname)}\b", haystack):
                    scores.append(92.0)
                else:
                    scores.append(fuzz.partial_ratio(surname, haystack) * 0.85)

        return max(scores)
    
    async def _log_unmapped_event(self, normalized_event: Dict) -> None:
        """
        Log an unmapped event for manual review.
        
        Implements memory management to prevent unbounded growth.
        Keeps only the most recent MAX_UNMAPPED_EVENTS events.
        
        Args:
            normalized_event: The event that couldn't be matched
        """
        unmapped = {
            "event_id": normalized_event["event_id"],
            "sport": normalized_event["sport"],
            "home": normalized_event["home_name_cleaned"],
            "away": normalized_event["away_name_cleaned"],
            "date": normalized_event["game_date_et"],
            "home_original": normalized_event["home_name_original"],
            "away_original": normalized_event["away_name_original"]
        }
        
        async with self._unmapped_lock:
            # Memory management: limit list size
            if len(self.unmapped_events) >= self.max_unmapped_events:
                # Remove oldest event (FIFO)
                self.unmapped_events.pop(0)
                logger.debug(
                    f"Unmapped events list reached limit ({self.max_unmapped_events}), "
                    f"removed oldest event"
                )
            
            self.unmapped_events.append(unmapped)
        
        # Log warning for unmapped events
        logger.warning(
            f"Unmapped event: {unmapped['sport']} {unmapped['home']} vs {unmapped['away']} "
            f"on {unmapped['date']} (original: {unmapped['home_original']} vs {unmapped['away_original']})"
        )
    
    def _validate_market_freshness(
        self, 
        result: MatchResult, 
        event_id: str,
        buffer_seconds: Optional[int] = None
    ) -> Optional[MatchResult]:
        """
        Validate that markets are not closing soon (staleness check).
        
        This prevents trading on markets that are about to close.
        
        Args:
            result: MatchResult to validate
            event_id: Pinnacle event ID (for logging)
            buffer_seconds: How many seconds before close to reject (optional, uses instance default if not provided)
            
        Returns:
            MatchResult if valid, None if markets are closing soon
        """
        if not result or not result.tickers:
            return result
        
        # Use instance default if not provided
        if buffer_seconds is None:
            buffer_seconds = self.market_freshness_buffer_seconds
        
        # Validate tickers list is not empty
        if len(result.tickers) == 0:
            logger.warning(
                f"MatchResult for event {event_id} has empty tickers list, rejecting"
            )
            return None
        
        # Check first ticker (all markets for same event should have same close time)
        try:
            is_closing_soon = self.market_index.is_market_closing_soon(
                result.tickers[0], 
                buffer_seconds
            )
            
            if is_closing_soon:
                logger.warning(
                    f"Market {result.tickers[0]} is closing within {buffer_seconds}s, "
                    f"rejecting match for event {event_id}"
                )
                return None
            
            return result
            
        except ValueError as e:
            # Market not found in index (could be closed or index needs refresh)
            logger.error(
                f"Market validation failed for event {event_id}: {e}. "
                f"Market may be closed or index needs refresh."
            )
            return None
        except StaleCloseTimeError as e:
            logger.warning(
                f"Stale close time data for event {event_id}: {e}. Rejecting match."
            )
            return None
        except Exception as e:
            logger.error(
                f"Unexpected error validating market freshness for event {event_id}: {e}",
                exc_info=True
            )
            return None
    
    async def get_stats(self) -> Dict:
        """
        Get matching statistics (thread-safe).
        
        Returns:
            Dict with statistics
        """
        async with self._stats_lock:
            stats_copy = self.stats.copy()
        
        total = stats_copy["total_attempts"]
        
        if total == 0:
            return {**stats_copy, "match_rate": "0.00%", "tier1_rate": "0.00%"}
        
        match_rate = (
            (stats_copy["tier1_hits"] + stats_copy["tier2_hits"] + stats_copy["tier3_hits"])
            / total * 100
        )
        tier1_rate = stats_copy["tier1_hits"] / total * 100
        
        return {
            **stats_copy,
            "match_rate": f"{match_rate:.2f}%",
            "tier1_rate": f"{tier1_rate:.2f}%"
        }
    
    async def get_unmapped_events(self) -> List[Dict]:
        """
        Get list of unmapped events for review (thread-safe).
        
        Returns:
            List of unmapped event dicts
        """
        async with self._unmapped_lock:
            return self.unmapped_events.copy()
    
    async def clear_unmapped_events(self) -> None:
        """Clear the unmapped events list (thread-safe)."""
        async with self._unmapped_lock:
            self.unmapped_events.clear()
    
    async def reset_tier2_circuit_breaker(self) -> None:
        """
        Manually reset the Tier 2 circuit breaker.
        
        Use this after resolving performance issues that caused the circuit to open.
        """
        async with self._tier2_circuit_lock:
            self._tier2_circuit_open = False
            self._tier2_consecutive_failures = 0
        logger.info("Tier 2 circuit breaker manually RESET. Fuzzy matching re-enabled.")
    
    async def reset_stats(self) -> None:
        """Reset statistics counters (thread-safe)."""
        async with self._stats_lock:
            for key in self.stats:
                self.stats[key] = 0
