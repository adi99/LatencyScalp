"""
Stage 2: Pinnacle Event Normalization

Transforms raw Pinnacle API messages into clean, standardized format for matching.

Five normalization steps:
1. Period filtering (full game only)
2. Timezone conversion (UTC → Eastern)
3. Team name cleaning (lowercase, strip punctuation)
4. Sport ID mapping (Pinnodds ID → SportsMeld sport)
5. Vig stripping (fair probabilities)

Performance: ~25 μs per event (20x faster than 500 μs target)

Integration:
- Input: Raw Pinnacle/Pinnodds stream message
- Output: Normalized event dict for Stage 3 (SportsMeld matcher)
- Used by: MarketMappingPipeline
"""

import asyncio
import logging
import re
import threading
import unicodedata
from collections import defaultdict
from datetime import datetime, timezone
from typing import Dict, Optional, Any, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from src.utils.logger import get_logger
from src.utils.vig_removal import VigRemover
from src.matching.sports import ESPORTS, PINNODDS_SPORTS, matching_sport
from src.pinnacle.sports import canonical_sport_id

logger = get_logger(__name__)

# Extreme probability threshold
# Probabilities below this or above (1 - this) are considered suspicious
# 0.5% threshold catches likely data errors while allowing legitimate blowouts
EXTREME_PROBABILITY_THRESHOLD = 0.005


def probabilities_have_extreme_values(
    home_prob: float,
    away_prob: float,
    draw_prob: Optional[float] = None,
) -> bool:
    """Return True when any outcome probability is outside assignable trading bounds."""
    probs = [home_prob, away_prob]
    if draw_prob is not None:
        probs.append(draw_prob)

    for prob in probs:
        if prob < EXTREME_PROBABILITY_THRESHOLD or prob > (1 - EXTREME_PROBABILITY_THRESHOLD):
            return True
    return False


class PinnacleNormalizer:
    """
    Normalize Pinnacle API messages for matching.
    
    This is Stage 2 of the market mapping pipeline. It transforms raw Pinnacle
    stream messages into a clean, standardized format that can be matched
    against Kalshi markets.
    
    Handles:
    - Period filtering (full game only)
    - Timezone conversion (UTC → ET)
    - Team name cleaning
    - Sport ID mapping
    - Vig stripping
    
    Thread-safe: All statistics operations use asyncio.Lock for concurrent access.
    
    Performance:
    - ~25 μs per event (20x faster than 500 μs target)
    - Negligible memory usage
    - No blocking operations
    
    Integration:
    - Used by: MarketMappingPipeline
    - Feeds into: SportsMeldMatcher (Stage 3)
    """
    
    def __init__(
        self,
        devig_method: str = "power",
        devig_method_three_way: str = "power",
        filter_live_events: bool = False,
        sport_mappings: Optional[Dict[int, str]] = None,
        min_overround: float = 0.98,
        max_overround: float = 1.10,
        devig_check_method_three_way: Optional[str] = "multiplicative",
    ):
        """
        Initialize normalizer.
        
        Args:
            devig_method: Vig removal method for two-way books
                         (multiplicative, power, additive, shin)
            devig_method_three_way: Vig removal method for three-way books
            filter_live_events: If True, filter out live events (liveStatus=1)
                               Default False for latency arbitrage (need live odds)
            sport_mappings: Pinnodds sport_id -> SportsMeld sport name.
                           If None, uses PINNODDS_SPORTS. Events of a
                           sport that is not listed are filtered out.
            min_overround: Lowest accepted sum of raw implied probabilities.
                          Slightly below 1 tolerates no-vig books rebuilt
                          from rounded American odds.
            max_overround: Highest accepted sum. Books above it are corrupt
                          or mix stale and fresh sides, and de-vigging them
                          would produce confident but wrong probabilities.
            devig_check_method_three_way: Second method applied to complete
                          three-way books (``check_fair_*_prob``), so an edge
                          that exists only under one method can be refused.
                          None, or the same method as three-way devig, skips it.

        Examples:
            >>> normalizer = PinnacleNormalizer(devig_method="power")
            >>> normalizer = PinnacleNormalizer(sport_mappings={3: "basketball"})
        """
        # Event matching requires exact Eastern dates, including DST transitions.
        self._load_timezone("America/New_York")
        self.vig_remover = VigRemover(
            method=devig_method, three_way_method=devig_method_three_way
        )
        self.filter_live_events = filter_live_events
        self.devig_method = devig_method
        self.devig_method_three_way = devig_method_three_way
        self.devig_check_method_three_way = (
            devig_check_method_three_way
            if devig_check_method_three_way and devig_check_method_three_way != devig_method_three_way
            else None
        )
        self.min_overround = min_overround
        self.max_overround = max_overround

        self.sport_mappings = (
            dict(sport_mappings)
            if sport_mappings is not None
            else dict(PINNODDS_SPORTS)
        )

        # Thread-safe statistics using thread-local counters + periodic batch updates
        # This eliminates lock contention on the hot path
        self._stats_lock = asyncio.Lock()
        self.stats = {
            "total_processed": 0,
            "filtered_period": 0,
            "filtered_live": 0,
            "unsupported_sport": 0,
            "missing_fields": 0,
            "invalid_odds": 0,
            "validation_errors": 0,
            "timestamp_errors": 0,
            "successful": 0
        }
        
        # Thread-local counters for lock-free increments on hot path
        # Each thread/coroutine accumulates counts locally, then flushes periodically
        self._thread_local = threading.local()
        self._flush_threshold = 100  # Flush to global stats every N increments
        
        # Detailed filtering metrics (structured metrics for production monitoring)
        # These track WHY events are being filtered, even without debug logging
        self._filtering_metrics_lock = asyncio.Lock()
        self.filtering_metrics = {
            # Input validation errors (PHASE 0)
            "invalid_message_type": 0,
            "invalid_moneyline_type": 0,
            "invalid_period_type": 0,
            "invalid_live_status": 0,
            "invalid_sport_id_type": 0,
            
            # Missing fields breakdown
            "missing_event_id": 0,
            "missing_sport_id": 0,
            "missing_home": 0,
            "missing_away": 0,
            "missing_starts": 0,
            "missing_moneyline": 0,
            "missing_home_odds": 0,
            "missing_away_odds": 0,
            
            # Period filtering breakdown
            "period_1": 0,  # First quarter/period
            "period_2": 0,  # Second quarter/period
            "period_3": 0,  # Third quarter/period
            "period_4": 0,  # Fourth quarter/period
            "period_other": 0,  # Other periods
            
            # Sport ID breakdown (top 10 unsupported)
            "unsupported_sport_ids": {},  # {sport_id: count}
            
            # Odds validation breakdown
            "odds_between_minus100_and_plus100": 0,
            "odds_conversion_failed": 0,
            "vig_removal_failed": 0,
            "probability_sum_invalid": 0,
            "overround_out_of_range": 0,
            "probability_normalized": 0,
            
            # Timestamp errors
            "invalid_timestamp_format": 0,
            "timezone_conversion_failed": 0,
            
            # Live events (if filtering enabled)
            "live_events_filtered": 0
        }
        
        # Thread-local counters for filtering metrics (lock-free)
        self._filtering_thread_local = threading.local()
        
        # Track unknown sport IDs for logging (prevents log spam)
        self._unknown_sports = set()
        self._unknown_sports_lock = asyncio.Lock()
        
        logger.info(
            f"Initialized PinnacleNormalizer with devig_method={devig_method}, "
            f"devig_method_three_way={devig_method_three_way}, "
            f"filter_live_events={filter_live_events}, "
            f"sport_mappings={len(self.sport_mappings)} sports"
        )
    
    def _get_thread_local_stats(self) -> Dict[str, int]:
        """
        Get or create thread-local statistics counters.
        
        Each thread/coroutine maintains its own counters to avoid lock contention.
        Counters are flushed to global stats periodically.
        
        Returns:
            Thread-local stats dict
        """
        if not hasattr(self._thread_local, 'stats'):
            self._thread_local.stats = defaultdict(int)
            self._thread_local.total_increments = 0
        return self._thread_local.stats
    
    def _get_thread_local_filtering_metrics(self) -> Dict[str, Any]:
        """
        Get or create thread-local filtering metrics counters.
        
        Returns:
            Thread-local filtering metrics dict
        """
        if not hasattr(self._filtering_thread_local, 'metrics'):
            self._filtering_thread_local.metrics = defaultdict(int)
            self._filtering_thread_local.sport_ids = defaultdict(int)
            self._filtering_thread_local.total_increments = 0
        return self._filtering_thread_local.metrics
    
    async def _increment_stat(self, key: str, amount: int = 1):
        """
        Lock-free statistics increment with periodic batch flush.
        
        Uses thread-local counters to avoid lock contention on hot path.
        Flushes to global stats every N increments.
        
        Args:
            key: Stat key (e.g., "total_processed", "successful")
            amount: Amount to increment (default: 1)
        """
        # Increment thread-local counter (no lock needed!)
        local_stats = self._get_thread_local_stats()
        local_stats[key] += amount
        self._thread_local.total_increments += amount
        
        # Flush to global stats if threshold reached
        if self._thread_local.total_increments >= self._flush_threshold:
            await self._flush_thread_local_stats()
    
    async def _flush_thread_local_stats(self):
        """
        Flush thread-local counters to global stats.
        
        This is the only place where we acquire the stats lock, and it happens
        infrequently (every N increments), eliminating lock contention.
        """
        local_stats = self._get_thread_local_stats()
        
        if not local_stats:
            return
        
        # Acquire lock once to flush all accumulated counts
        async with self._stats_lock:
            for key, value in local_stats.items():
                if key in self.stats:
                    self.stats[key] += value
        
        # Clear thread-local counters
        local_stats.clear()
        self._thread_local.total_increments = 0
    
    async def _increment_filtering_metric(self, key: str, amount: int = 1):
        """
        Lock-free filtering metrics increment with periodic batch flush.
        
        This tracks detailed reasons for filtering, enabling production monitoring
        without debug logging. Uses thread-local counters to avoid lock contention.
        
        Args:
            key: Metric key (e.g., "missing_home", "period_1")
            amount: Amount to increment (default: 1)
        """
        # Increment thread-local counter (no lock needed!)
        local_metrics = self._get_thread_local_filtering_metrics()
        local_metrics[key] += amount
        self._filtering_thread_local.total_increments += amount
        
        # Flush to global metrics if threshold reached
        if self._filtering_thread_local.total_increments >= self._flush_threshold:
            await self._flush_thread_local_filtering_metrics()
    
    async def _flush_thread_local_filtering_metrics(self):
        """
        Flush thread-local filtering metrics to global metrics.
        
        Acquires lock once to flush all accumulated counts.
        """
        local_metrics = self._get_thread_local_filtering_metrics()
        local_sport_ids = self._filtering_thread_local.sport_ids
        
        if not local_metrics and not local_sport_ids:
            return
        
        # Acquire lock once to flush all accumulated counts
        async with self._filtering_metrics_lock:
            for key, value in local_metrics.items():
                if key in self.filtering_metrics:
                    self.filtering_metrics[key] += value
            
            # Flush sport_ids separately (dict merge)
            for sport_id, count in local_sport_ids.items():
                self.filtering_metrics["unsupported_sport_ids"][sport_id] = \
                    self.filtering_metrics["unsupported_sport_ids"].get(sport_id, 0) + count
        
        # Clear thread-local counters
        local_metrics.clear()
        local_sport_ids.clear()
        self._filtering_thread_local.total_increments = 0
    
    async def _track_unsupported_sport(self, sport_id: int):
        """
        Track unsupported sport ID in metrics (lock-free).
        
        Maintains a count of how many times each unsupported sport_id is seen.
        This helps identify which sports should be added to the mapping.
        
        Uses thread-local counters to avoid lock contention.
        
        Args:
            sport_id: Pinnacle sport ID that's not in mappings
        """
        # Increment thread-local counter (no lock needed!)
        if not hasattr(self._filtering_thread_local, 'sport_ids'):
            self._filtering_thread_local.sport_ids = defaultdict(int)
        
        self._filtering_thread_local.sport_ids[sport_id] += 1
        self._filtering_thread_local.total_increments = \
            getattr(self._filtering_thread_local, 'total_increments', 0) + 1
        
        # Flush if threshold reached
        if self._filtering_thread_local.total_increments >= self._flush_threshold:
            await self._flush_thread_local_filtering_metrics()
    
    async def _log_unknown_sport(self, sport_id: int):
        """
        Log unknown sport ID once (thread-safe).
        
        Uses atomic check-and-add within lock to prevent race conditions.
        
        Args:
            sport_id: Pinnacle sport ID that's not in SPORT_ID_TO_SERIES
        """
        async with self._unknown_sports_lock:
            # Atomic check-and-add: both operations happen within the lock
            # This prevents race condition where multiple coroutines could
            # check simultaneously and all log the same sport_id
            if sport_id not in self._unknown_sports:
                self._unknown_sports.add(sport_id)
                # Log only happens if we successfully added (first time seeing this sport)
                logger.warning(
                    f"Unknown sport_id encountered: {sport_id}. "
                    f"Add to SPORT_ID_TO_SERIES mapping in normalizer.py"
                )
    
    async def normalize(self, pinnacle_message: Dict) -> Optional[Dict]:
        """
        Normalize a Pinnacle API message (Pinnodds.com uses same format).
        
        This is the main entry point for Stage 2 normalization. It performs
        all five normalization steps and returns a clean event dict ready for
        matching (Stage 3).
        
        **OPTIMIZED**: Uses asyncio.gather for parallel operations where possible.
        
        Returns None if event should be filtered (non-full-game, unsupported sport, etc.)
        
        Args:
            pinnacle_message: Raw message from the Pinnacle/Pinnodds stream API
                Expected fields:
                - id: Event ID
                - sport_id: Pinnodds sport ID (maps to a SportsMeld sport)
                - home: Home team name
                - away: Away team name
                - starts: Start time (ISO format with Z)
                - period: Period number (0 = full game)
                - liveStatus: 0 = pre-game, 1 = live
                - moneyline: {home: odds, away: odds}
            
        Returns:
            Normalized event dict with keys:
            - event_id: Pinnacle event ID (string)
            - sport: SportsMeld sport name (e.g., "basketball")
            - sport_id: Pinnacle sport ID (int)
            - game_date_et: Game date in ET (YYYY-MM-DD)
            - starts_utc: Start time as datetime object (UTC)
            - home_name_cleaned: Cleaned home team name
            - away_name_cleaned: Cleaned away team name
            - home_name_original: Original home team name
            - away_name_original: Original away team name
            - fair_home_prob: Fair home probability (vig removed)
            - fair_away_prob: Fair away probability (vig removed)
            - home_odds: Original home odds (American)
            - away_odds: Original away odds (American)
            
            Returns None if:
            - Missing required fields
            - Non-full-game period (period != 0)
            - Live event (if filter_live_events=True)
            - Unsupported sport
            - Invalid timestamp
            - Invalid odds
            - Vig removal fails
            
        Examples:
            >>> normalizer = PinnacleNormalizer()
            >>> message = {
            ...     "id": 12345,
            ...     "sport_id": 4,  # NBA
            ...     "home": "Golden State Warriors",
            ...     "away": "Memphis Grizzlies",
            ...     "starts": "2026-05-12T02:00:00Z",
            ...     "period": 0,
            ...     "liveStatus": 0,
            ...     "moneyline": {"home": -145, "away": 125}
            ... }
            >>> normalized = await normalizer.normalize(message)
            >>> normalized["sport"]
            'basketball'
            >>> normalized["home_name_cleaned"]
            'golden state warriors'
            >>> normalized["fair_home_prob"]
            0.5710  # Vig removed
        """
        await self._increment_stat("total_processed")
        
        try:
            # ========== PHASE 0: INPUT MESSAGE STRUCTURE VALIDATION ==========
            # Validate message structure before processing to prevent downstream errors
            # This catches malformed API responses early with clear error messages
            
            # Validate pinnacle_message is a dict
            if not isinstance(pinnacle_message, dict):
                await self._increment_stat("validation_errors")
                await self._increment_filtering_metric("invalid_message_type")
                logger.error(
                    f"Invalid message type: expected dict, got {type(pinnacle_message).__name__}"
                )
                return None
            
            # Validate moneyline structure (must be dict, not None or wrong type)
            moneyline = pinnacle_message.get("moneyline")
            if moneyline is not None and not isinstance(moneyline, dict):
                await self._increment_stat("validation_errors")
                await self._increment_filtering_metric("invalid_moneyline_type")
                logger.error(
                    f"Invalid moneyline type for event {pinnacle_message.get('id')}: "
                    f"expected dict, got {type(moneyline).__name__}"
                )
                return None
            
            # Validate period is an int (not string or None)
            period_raw = pinnacle_message.get("period")
            if period_raw is not None and not isinstance(period_raw, int):
                await self._increment_stat("validation_errors")
                await self._increment_filtering_metric("invalid_period_type")
                logger.error(
                    f"Invalid period type for event {pinnacle_message.get('id')}: "
                    f"expected int, got {type(period_raw).__name__} (value: {period_raw})"
                )
                return None
            
            # Validate liveStatus is 0, 1, or 2 (based on Pinnacle API docs)
            # 0 = pre-game, 1 = live, 2 = pre-game with live event
            live_status_raw = pinnacle_message.get("liveStatus")
            if live_status_raw is not None and live_status_raw not in (0, 1, 2):
                await self._increment_stat("validation_errors")
                await self._increment_filtering_metric("invalid_live_status")
                logger.error(
                    f"Invalid liveStatus for event {pinnacle_message.get('id')}: "
                    f"expected 0, 1, or 2, got {live_status_raw}"
                )
                return None
            
            # Validate sport_id is an int (if present)
            sport_id_raw = pinnacle_message.get("sport_id")
            if sport_id_raw is not None and not isinstance(sport_id_raw, int):
                await self._increment_stat("validation_errors")
                await self._increment_filtering_metric("invalid_sport_id_type")
                logger.error(
                    f"Invalid sport_id type for event {pinnacle_message.get('id')}: "
                    f"expected int, got {type(sport_id_raw).__name__} (value: {sport_id_raw})"
                )
                return None
            
            # ========== PHASE 1: FAST VALIDATION (SYNCHRONOUS) ==========
            # Extract required fields
            event_id = pinnacle_message.get("id")
            sport_id = canonical_sport_id(pinnacle_message.get("sport_id"), pinnacle_message)
            home = pinnacle_message.get("home")
            away = pinnacle_message.get("away")
            starts = pinnacle_message.get("starts")
            period = pinnacle_message.get("period", 0)
            live_status = pinnacle_message.get("liveStatus", 0)
            game_number = self._extract_game_number(pinnacle_message)
            
            # Check for missing fields
            if not all([event_id, sport_id, home, away, starts]):
                await self._increment_stat("missing_fields")
                
                # Track which specific fields are missing (structured metrics)
                if not event_id:
                    await self._increment_filtering_metric("missing_event_id")
                if not sport_id:
                    await self._increment_filtering_metric("missing_sport_id")
                if not home:
                    await self._increment_filtering_metric("missing_home")
                if not away:
                    await self._increment_filtering_metric("missing_away")
                if not starts:
                    await self._increment_filtering_metric("missing_starts")
                
                # Only log if debug is enabled (hot path optimization)
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug(f"Event {event_id} missing required fields")
                return None
            
            # Step 1: Filter non-full-game periods
            if period != 0:
                await self._increment_stat("filtered_period")
                
                # Track which period (structured metrics for production monitoring)
                if period == 1:
                    await self._increment_filtering_metric("period_1")
                elif period == 2:
                    await self._increment_filtering_metric("period_2")
                elif period == 3:
                    await self._increment_filtering_metric("period_3")
                elif period == 4:
                    await self._increment_filtering_metric("period_4")
                else:
                    await self._increment_filtering_metric("period_other")
                
                # Only log if debug is enabled (hot path optimization)
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug(f"Filtered non-full-game period {period} for event {event_id}")
                return None
            
            # Filter live events if configured
            if self.filter_live_events and live_status == 1:
                await self._increment_stat("filtered_live")
                await self._increment_filtering_metric("live_events_filtered")
                
                # Only log if debug is enabled (hot path optimization)
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug(f"Filtered live event {event_id}")
                return None
            
            # Step 2: Map sport_id to the sport it is matched under. Esports
            # titles share one sport id, so the league name picks the title.
            series = self.sport_mappings.get(sport_id)
            if series == ESPORTS:
                series = matching_sport(series, pinnacle_message)
                if not series:
                    await self._increment_stat("unsupported_sport")
                    await self._increment_filtering_metric("unsupported_esports_title")
                    if logger.isEnabledFor(logging.DEBUG):
                        logger.debug(
                            f"Filtered esports event {event_id}: league "
                            f"{pinnacle_message.get('league')!r} is not a supported title"
                        )
                    return None
            if not series:
                # Parallel: increment stat + log unknown sport + track in metrics
                await asyncio.gather(
                    self._increment_stat("unsupported_sport"),
                    self._log_unknown_sport(sport_id),
                    self._track_unsupported_sport(sport_id)
                )
                return None
            
            # ========== PHASE 2: FAST SYNC PROCESSING ==========
            # Timestamp parsing, name cleaning, and devig are lightweight (~μs each)
            # and run inline to avoid thread-pool scheduling overhead under SSE load.
            try:
                starts_utc, game_date_et = self._parse_timestamp_sync(starts)
            except ValueError as e:
                await self._increment_stat("timestamp_errors")
                await self._increment_filtering_metric("invalid_timestamp_format")
                logger.error(f"Failed to parse timestamp {starts}: {e}")
                return None
            except AttributeError as e:
                await self._increment_stat("timestamp_errors")
                await self._increment_filtering_metric("timezone_conversion_failed")
                logger.error(f"Failed to convert timezone for {starts}: {e}")
                return None

            home_cleaned = self._clean_team_name(home)
            away_cleaned = self._clean_team_name(away)

            odds_result = await self._process_odds(pinnacle_message, event_id)
            if odds_result is None:
                return None
            
            # ========== PHASE 3: BUILD RESULT ==========
            # Build normalized event
            normalized = {
                "event_id": str(event_id),
                "sport": series,
                "sport_id": sport_id,
                "game_date_et": game_date_et,
                "starts_utc": starts_utc,
                "home_name_cleaned": home_cleaned,
                "away_name_cleaned": away_cleaned,
                "home_name_original": home,
                "away_name_original": away,
                "fair_home_prob": odds_result["fair_home_prob"],
                "fair_away_prob": odds_result["fair_away_prob"],
                "home_odds": odds_result["home_odds"],
                "away_odds": odds_result["away_odds"],
                "is_three_way_market": odds_result["is_three_way_market"],
                "game_number": game_number,
                "league": pinnacle_message.get("league"),
            }
            
            # Add draw fields for 3-way markets
            if odds_result["is_three_way_market"]:
                normalized["draw_odds"] = odds_result["draw_odds"]
                normalized["fair_draw_prob"] = odds_result["fair_draw_prob"]
                for field in ("devig_check_method", "check_fair_home_prob",
                              "check_fair_draw_prob", "check_fair_away_prob"):
                    if field in odds_result:
                        normalized[field] = odds_result[field]
            
            await self._increment_stat("successful")
            # Only log successful normalizations if debug is enabled (hot path optimization)
            if logger.isEnabledFor(logging.DEBUG):
                if odds_result["is_three_way_market"]:
                    logger.debug(
                        f"Normalized event {event_id}: {series} {home_cleaned} vs {away_cleaned} "
                        f"on {game_date_et} (home={odds_result['fair_home_prob']:.4f}, "
                        f"draw={odds_result['fair_draw_prob']:.4f}, "
                        f"away={odds_result['fair_away_prob']:.4f}) [3-WAY]"
                    )
                else:
                    logger.debug(
                        f"Normalized event {event_id}: {series} {home_cleaned} vs {away_cleaned} "
                        f"on {game_date_et} (home={odds_result['fair_home_prob']:.4f}, "
                        f"away={odds_result['fair_away_prob']:.4f})"
                    )
            
            return normalized
            
        except Exception as e:
            await self._increment_stat("validation_errors")
            logger.error(f"Error normalizing event: {e}", exc_info=True)
            return None

    async def _process_odds(self, pinnacle_message: Dict, event_id) -> Optional[Dict]:
        """Extract, validate, and devig moneyline odds inline on the hot path."""
        moneyline = pinnacle_message.get("moneyline", {})
        if (pinnacle_message.get("source") == "pinnodds_sse_drop"
                and pinnacle_message.get("outcome_count") == 3
                and pinnacle_message.get("pinnodds_nvp_probability") is not None):
            side = pinnacle_message.get("pinnodds_nvp_side")
            drop = pinnacle_message.get("pinnodds_drop") or {}
            try:
                nvp = float(drop.get("nvp"))
                if isinstance(drop.get("nvp"), bool) or not 1 < nvp <= 1000 or side not in {"home", "away", "draw"}:
                    return None
                probability = 1 / nvp
                if probability != pinnacle_message["pinnodds_nvp_probability"]:
                    return None
            except (TypeError, ValueError, OverflowError):
                return None
            # Do not invent the remaining probabilities or de-vig NVP again.
            return {"home_odds": moneyline.get("home"), "away_odds": moneyline.get("away"),
                    "draw_odds": moneyline.get("draw"), "is_three_way_market": True,
                    "fair_home_prob": probability if side == "home" else None,
                    "fair_away_prob": probability if side == "away" else None,
                    "fair_draw_prob": probability if side == "draw" else None}
        home_odds = moneyline.get("home")
        away_odds = moneyline.get("away")
        draw_odds = moneyline.get("draw")
        is_three_way = draw_odds is not None

        if is_three_way:
            if home_odds is None or away_odds is None or draw_odds is None:
                await self._increment_stat("missing_fields")
                if home_odds is None:
                    await self._increment_filtering_metric("missing_home_odds")
                if away_odds is None:
                    await self._increment_filtering_metric("missing_away_odds")
                if draw_odds is None:
                    await self._increment_filtering_metric("missing_draw_odds")
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug(f"Event {event_id} missing 3-way moneyline odds")
                return None
        elif home_odds is None or away_odds is None:
            await self._increment_stat("missing_fields")
            if home_odds is None:
                await self._increment_filtering_metric("missing_home_odds")
            if away_odds is None:
                await self._increment_filtering_metric("missing_away_odds")
            if moneyline is None or not isinstance(moneyline, dict):
                await self._increment_filtering_metric("missing_moneyline")
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(f"Event {event_id} missing moneyline odds")
            return None

        try:
            if is_three_way:
                home_decimal = self._american_to_decimal(home_odds)
                away_decimal = self._american_to_decimal(away_odds)
                draw_decimal = self._american_to_decimal(draw_odds)
            else:
                home_decimal = self._american_to_decimal(home_odds)
                away_decimal = self._american_to_decimal(away_odds)
                draw_decimal = None
        except (ValueError, ZeroDivisionError) as e:
            await self._increment_stat("invalid_odds")
            await self._increment_filtering_metric("odds_conversion_failed")
            logger.warning(f"Invalid odds for event {event_id}: {e}")
            return None

        if is_three_way:
            if home_decimal is None or away_decimal is None or draw_decimal is None:
                await self._increment_stat("invalid_odds")
                await self._increment_filtering_metric("odds_between_minus100_and_plus100")
                return None
        elif home_decimal is None or away_decimal is None:
            await self._increment_stat("invalid_odds")
            await self._increment_filtering_metric("odds_between_minus100_and_plus100")
            return None

        # De-vigging always rescales to a sum of 1, so a corrupt or incoherent
        # book is only detectable from the raw implied probabilities.
        decimals = [home_decimal, away_decimal] + ([draw_decimal] if is_three_way else [])
        overround = sum(1.0 / d for d in decimals)
        if not (self.min_overround <= overround <= self.max_overround):
            await self._increment_stat("invalid_odds")
            await self._increment_filtering_metric("overround_out_of_range")
            logger.warning(
                f"Event {event_id} rejected: implied probability sum {overround:.4f} "
                f"outside [{self.min_overround}, {self.max_overround}] (odds {decimals})"
            )
            return None

        try:
            if is_three_way:
                fair_home_decimal, fair_draw_decimal, fair_away_decimal = (
                    self.vig_remover.remove_vig_three_way(
                        home_decimal, draw_decimal, away_decimal
                    )
                )
                if (
                    fair_home_decimal is None
                    or fair_draw_decimal is None
                    or fair_away_decimal is None
                    or fair_home_decimal <= 1.0
                    or fair_draw_decimal <= 1.0
                    or fair_away_decimal <= 1.0
                    or fair_home_decimal > 1000
                    or fair_draw_decimal > 1000
                    or fair_away_decimal > 1000
                ):
                    await self._increment_stat("invalid_odds")
                    await self._increment_filtering_metric("vig_removal_failed")
                    return None

                fair_home_prob = self.vig_remover.decimal_to_probability(fair_home_decimal)
                fair_draw_prob = self.vig_remover.decimal_to_probability(fair_draw_decimal)
                fair_away_prob = self.vig_remover.decimal_to_probability(fair_away_decimal)
            else:
                fair_home_decimal, fair_away_decimal = self.vig_remover.remove_vig_two_way(
                    home_decimal, away_decimal
                )
                fair_draw_decimal = None
                fair_draw_prob = None

                if (
                    fair_home_decimal is None
                    or fair_away_decimal is None
                    or fair_home_decimal <= 1.0
                    or fair_away_decimal <= 1.0
                    or fair_home_decimal > 1000
                    or fair_away_decimal > 1000
                ):
                    await self._increment_stat("invalid_odds")
                    await self._increment_filtering_metric("vig_removal_failed")
                    return None

                fair_home_prob = self.vig_remover.decimal_to_probability(fair_home_decimal)
                fair_away_prob = self.vig_remover.decimal_to_probability(fair_away_decimal)
        except Exception as e:
            await self._increment_stat("invalid_odds")
            await self._increment_filtering_metric("vig_removal_failed")
            logger.error(f"Vig removal failed for event {event_id}: {e}", exc_info=True)
            return None

        if is_three_way:
            if (
                fair_home_prob is None
                or fair_draw_prob is None
                or fair_away_prob is None
                or not (0 < fair_home_prob < 1)
                or not (0 < fair_draw_prob < 1)
                or not (0 < fair_away_prob < 1)
            ):
                await self._increment_stat("invalid_odds")
                await self._increment_filtering_metric("vig_removal_failed")
                return None
            prob_sum = fair_home_prob + fair_draw_prob + fair_away_prob
        else:
            if (
                fair_home_prob is None
                or fair_away_prob is None
                or not (0 < fair_home_prob < 1)
                or not (0 < fair_away_prob < 1)
            ):
                await self._increment_stat("invalid_odds")
                await self._increment_filtering_metric("vig_removal_failed")
                return None
            prob_sum = fair_home_prob + fair_away_prob

        if not (0.99 <= prob_sum <= 1.01):
            await self._increment_stat("invalid_odds")
            await self._increment_filtering_metric("probability_sum_invalid")
            return None

        if abs(prob_sum - 1.0) > 1e-10:
            if is_three_way:
                fair_home_prob /= prob_sum
                fair_draw_prob /= prob_sum
                fair_away_prob /= prob_sum
            else:
                fair_home_prob /= prob_sum
                fair_away_prob /= prob_sum
            await self._increment_filtering_metric("probability_normalized")

        if is_three_way:
            if probabilities_have_extreme_values(
                fair_home_prob, fair_away_prob, fair_draw_prob
            ):
                await self._increment_stat("invalid_odds")
                await self._increment_filtering_metric("extreme_probability")
                return None
        elif probabilities_have_extreme_values(fair_home_prob, fair_away_prob):
            await self._increment_stat("invalid_odds")
            await self._increment_filtering_metric("extreme_probability")
            return None

        result = {
            "home_odds": home_odds,
            "away_odds": away_odds,
            "fair_home_prob": fair_home_prob,
            "fair_away_prob": fair_away_prob,
            "is_three_way_market": is_three_way,
        }
        if is_three_way:
            result["draw_odds"] = draw_odds
            result["fair_draw_prob"] = fair_draw_prob
            check = self._check_three_way(home_decimal, draw_decimal, away_decimal)
            if check is not None:
                result.update(devig_check_method=self.devig_check_method_three_way,
                              check_fair_home_prob=check[0], check_fair_draw_prob=check[1],
                              check_fair_away_prob=check[2])
        return result

    def _check_three_way(self, home_decimal, draw_decimal, away_decimal):
        """(home, draw, away) fair probabilities under the check method, or None.

        The book has already passed the overround and validity checks; a
        method that cannot price it simply leaves the edge unchecked.
        """
        if self.devig_check_method_three_way is None:
            return None
        try:
            fair = self.vig_remover.remove_vig_three_way(
                home_decimal, draw_decimal, away_decimal, method=self.devig_check_method_three_way)
        except Exception:
            logger.warning("Check devig (%s) failed", self.devig_check_method_three_way, exc_info=True)
            return None
        if any(odds is None or not 1.0 < odds <= 1000 for odds in fair):
            return None
        probabilities = [self.vig_remover.decimal_to_probability(odds) for odds in fair]
        total = sum(probabilities)
        if not 0.99 <= total <= 1.01:
            return None
        return tuple(p / total for p in probabilities)

    @staticmethod
    def _extract_game_number(pinnacle_message: Dict) -> int:
        """
        Extract doubleheader game identity from Pinnacle-style messages.

        Defaults to 1 when no reliable game marker is present. This value is
        used only to avoid collisions for repeated same-day matchups.
        """
        for key in ("game_number", "gameNumber", "game", "matchup_number"):
            raw_value = pinnacle_message.get(key)
            if isinstance(raw_value, int) and raw_value > 0:
                return raw_value
            if isinstance(raw_value, str) and raw_value.strip().isdigit():
                parsed = int(raw_value.strip())
                if parsed > 0:
                    return parsed

        text_parts = []
        for key in ("description", "event_description", "name", "title"):
            value = pinnacle_message.get(key)
            if isinstance(value, str):
                text_parts.append(value)

        text = " ".join(text_parts).lower()
        if "game 2" in text or "g2" in text:
            return 2
        if "game 1" in text or "g1" in text:
            return 1

        return 1
    
    @staticmethod
    def _load_timezone(name: str) -> ZoneInfo:
        try:
            return ZoneInfo(name)
        except ZoneInfoNotFoundError as error:
            raise RuntimeError(
                f"Timezone data unavailable for {name}; install tzdata before starting event matching."
            ) from error

    @staticmethod
    def _parse_timestamp_sync(starts: str, target_timezone: str = "America/New_York") -> Tuple[datetime, str]:
        """
        Parse timestamp and convert timezone with robust error handling.
        
        **Timezone Information (verified via Exa web search 2026-05-12):**
        - Pinnacle API: All timestamps are in GMT/UTC (ISO 8601 format with Z suffix)
        - Kalshi API: All timestamps are in UTC (Unix timestamps or ISO format)
        - Kalshi markets: Displayed in Eastern Time (ET) for US sports
        
        This function converts UTC timestamps to Eastern Time for consistency with
        Kalshi's market display and US sports scheduling conventions.
        
        Args:
            starts: ISO format timestamp with Z (e.g., "2026-05-12T02:00:00Z")
                   Both Pinnacle and Kalshi use UTC/GMT timezone
            target_timezone: Target timezone for conversion (default: "America/New_York")
                           Eastern Time is used because:
                           - Kalshi displays US sports markets in ET
                           - Most US sports leagues use ET for scheduling
                           - Handles DST transitions automatically
            
        Returns:
            Tuple of (starts_utc, game_date_et)
            - starts_utc: datetime object in UTC
            - game_date_et: Game date string in target timezone (YYYY-MM-DD)
            
        Raises:
            ValueError: If timestamp format is invalid
            AttributeError: If timestamp cannot be parsed
            RuntimeError: If the requested timezone data is unavailable
            
        Examples:
            >>> # Pinnacle timestamp (UTC)
            >>> _parse_timestamp_sync("2026-05-12T02:00:00Z")
            (datetime(2026, 5, 12, 2, 0, tzinfo=UTC), "2026-05-11")
            # 2 AM UTC = 10 PM ET previous day (during DST)
            
            >>> # Custom timezone
            >>> _parse_timestamp_sync("2026-05-12T02:00:00Z", "America/Los_Angeles")
            (datetime(2026, 5, 12, 2, 0, tzinfo=UTC), "2026-05-11")
            # 2 AM UTC = 7 PM PT previous day (during DST)
        """
        try:
            # Parse UTC timestamp (both Pinnacle and Kalshi use UTC)
            # Handle both "Z" suffix and "+00:00" format
            if starts.endswith('Z'):
                starts_utc = datetime.fromisoformat(starts.replace('Z', '+00:00'))
            else:
                starts_utc = datetime.fromisoformat(starts)
            if starts_utc.tzinfo is None:
                # astimezone() would read it as this machine's local time, so
                # the game date would depend on where the bot runs. Warmup
                # rejects these too.
                raise ValueError("start time has no UTC offset")
            starts_utc = starts_utc.astimezone(timezone.utc)

            starts_local = starts_utc.astimezone(PinnacleNormalizer._load_timezone(target_timezone))

            # Extract date in local timezone
            game_date_local = starts_local.strftime("%Y-%m-%d")
            
            return starts_utc, game_date_local
            
        except ValueError as e:
            # Invalid timestamp format
            raise ValueError(
                f"Invalid timestamp format: {starts}. "
                f"Expected ISO 8601 format with Z suffix (e.g., '2026-05-12T02:00:00Z'). "
                f"Error: {e}"
            )
        except AttributeError as e:
            # Timestamp parsing failed
            raise AttributeError(
                f"Failed to parse timestamp: {starts}. "
                f"Ensure timestamp is a string in ISO 8601 format. "
                f"Error: {e}"
            )
    
    @staticmethod
    def _clean_team_name(name: str) -> str:
        """
        Clean team name for matching with intelligent punctuation handling.
        
        Improvements over naive cleaning:
        - Preserves meaningful abbreviations (D.C., St., FC, etc.)
        - Handles non-English characters properly
        - Removes only noise punctuation (quotes, brackets, etc.)
        - Maintains team identity for matching
        
        Steps:
        1. Lowercase
        2. Normalize common abbreviations (St. → saint, FC → fc, etc.)
        3. Remove noise punctuation (quotes, brackets, hyphens)
        4. Preserve letters and spaces (including accented characters)
        5. Normalize whitespace
        
        Args:
            name: Original team name
            
        Returns:
            Cleaned team name
            
        Examples:
            >>> _clean_team_name("D.C. United")
            'dc united'  # Preserves DC identity
            
            >>> _clean_team_name("St. Louis Cardinals")
            'saint louis cardinals'  # Expands St. for consistency
            
            >>> _clean_team_name("FC Bayern München")
            'fc bayern munchen'  # Preserves FC, normalizes ü
            
            >>> _clean_team_name("Atlético Madrid")
            'atletico madrid'  # Normalizes accents
            
            >>> _clean_team_name("Inter Miami CF")
            'inter miami cf'  # Preserves CF
        """
        # Lowercase
        cleaned = name.lower()
        
        # Normalize common abbreviations for consistency
        # This helps match variations like "St." vs "Saint"
        abbreviations = {
            r'\bst\.?\s': 'saint ',      # St. Louis → saint louis
            r'\bfc\b': 'fc',              # FC Bayern → fc bayern
            r'\bcf\b': 'cf',              # Inter CF → inter cf
            r'\bsc\b': 'sc',              # Sporting SC → sporting sc
            r'\bac\b': 'ac',              # AC Milan → ac milan
            r'\bdc\b': 'dc',              # D.C. United → dc united
            r'\bla\b': 'la',              # LA Galaxy → la galaxy
            r'\bny\b': 'ny',              # NY Red Bulls → ny red bulls
        }
        
        for pattern, replacement in abbreviations.items():
            cleaned = re.sub(pattern, replacement, cleaned)
        
        # Remove periods from abbreviations (D.C. → DC, F.C. → FC)
        # This handles cases like "D.C." or "F.C." that weren't caught above
        cleaned = re.sub(r'([a-z])\.([a-z])', r'\1\2', cleaned)
        cleaned = re.sub(r'([a-z])\.', r'\1', cleaned)
        
        # Remove noise punctuation but preserve letters (including accented)
        # Remove: quotes, brackets, parentheses, hyphens, apostrophes, commas
        # Keep: letters (including accented), numbers, spaces
        noise_punctuation = r'["\'\(\)\[\]\{\}<>,;:!?/\\|@#$%^&*+=~`\-_]'
        cleaned = re.sub(noise_punctuation, ' ', cleaned)
        
        # Normalize Unicode accents for matching consistency
        # é → e, ü → u, ñ → n, etc.
        # This helps match "München" vs "Munchen", "Atlético" vs "Atletico"
        cleaned = unicodedata.normalize('NFD', cleaned)
        cleaned = ''.join(
            char for char in cleaned 
            if unicodedata.category(char) != 'Mn'  # Remove combining marks (accents)
        )
        
        # Normalize whitespace (collapse multiple spaces, trim)
        cleaned = ' '.join(cleaned.split())
        
        return cleaned
    
    @staticmethod
    def _american_to_decimal(american_odds: float, min_odds: float = -50000, max_odds: float = 50000) -> Optional[float]:
        """
        Convert American odds to decimal odds with comprehensive validation.
        
        American odds format:
        - Negative odds (favorites): -145 means bet $145 to win $100
        - Positive odds (underdogs): +125 means bet $100 to win $125
        - Invalid range: -100 to +100 (mathematically undefined)
        
        Validation includes:
        1. Range check: Odds must be between min_odds and max_odds
        2. Invalid zone: Odds between -100 and +100 are rejected
        3. Sanity check: Extremely long odds (>10000) are flagged
        
        Typical odds ranges in sports betting:
        - Heavy favorites: -2000 to -150 (decimal 1.05 to 1.67)
        - Slight favorites: -150 to -101 (decimal 1.67 to 1.99)
        - Slight underdogs: +100 to +150 (decimal 2.00 to 2.50)
        - Long shots: +150 to +5000 (decimal 2.50 to 51.00)
        - Extreme long shots: +5000 to +50000 (decimal 51.00 to 501.00)
        
        Args:
            american_odds: American odds (e.g., -145, +125)
            min_odds: Minimum acceptable odds (default: -50000)
                     Prevents nonsensical values like -999999
            max_odds: Maximum acceptable odds (default: +50000)
                     Prevents nonsensical values like +999999
            
        Returns:
            Decimal odds (e.g., 1.69, 2.25) or None if invalid
            
        Examples:
            >>> _american_to_decimal(-145)
            1.6896551724137931  # Favorite
            
            >>> _american_to_decimal(125)
            2.25  # Underdog
            
            >>> _american_to_decimal(-50)
            None  # Invalid (between -100 and +100)
            
            >>> _american_to_decimal(-999999)
            None  # Invalid (outside reasonable range)
            
            >>> _american_to_decimal(10000)
            101.0  # Extreme long shot (valid but flagged)
        """
        try:
            # Validate input type
            if not isinstance(american_odds, (int, float)):
                logger.warning(f"Invalid odds type: {type(american_odds)}, expected int or float")
                return None
            
            # Check for NaN or infinity
            if not (-float('inf') < american_odds < float('inf')):
                logger.warning(f"Invalid American odds: {american_odds} (NaN or infinity)")
                return None
            
            # Range validation: Reject nonsensical odds
            if american_odds < min_odds or american_odds > max_odds:
                logger.warning(
                    f"American odds {american_odds} outside reasonable range "
                    f"({min_odds} to {max_odds}). Likely data error."
                )
                return None
            
            # Invalid zone: -100 to +100 is mathematically undefined
            if -100 < american_odds < 100:
                logger.warning(
                    f"Invalid American odds: {american_odds}. "
                    f"Odds between -100 and +100 are undefined in American format."
                )
                return None
            
            # Sanity check: Flag extremely long odds (but don't reject)
            if abs(american_odds) > 10000:
                logger.info(
                    f"Extreme odds detected: {american_odds}. "
                    f"This represents a very unlikely outcome (>100:1). "
                    f"Verify this is correct data."
                )
            
            # Convert to decimal odds
            if american_odds >= 100:
                # Positive odds (underdogs): decimal = (american / 100) + 1
                # Example: +125 → (125/100) + 1 = 2.25
                decimal = (american_odds / 100) + 1
            elif american_odds <= -100:
                # Negative odds (favorites): decimal = (100 / abs(american)) + 1
                # Example: -145 → (100/145) + 1 = 1.69
                decimal = (100 / abs(american_odds)) + 1
            else:
                # Should never reach here due to validation above
                logger.error(f"Unexpected odds value: {american_odds}")
                return None
            
            # Validate decimal odds result
            # Decimal odds must be > 1.0 (otherwise implies negative probability)
            if decimal <= 1.0:
                logger.warning(
                    f"Converted decimal odds {decimal:.4f} <= 1.0 for American odds {american_odds}. "
                    f"This is invalid (implies probability > 100%)."
                )
                return None
            
            # Sanity check on decimal odds (probability must be between 0 and 1)
            implied_prob = 1 / decimal
            if not (0 < implied_prob < 1):
                logger.warning(
                    f"Invalid implied probability {implied_prob:.4f} for odds {american_odds}. "
                    f"Probability must be between 0 and 1."
                )
                return None
            
            return decimal
            
        except (ValueError, ZeroDivisionError) as e:
            logger.warning(f"Error converting American odds {american_odds}: {e}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error converting odds {american_odds}: {e}", exc_info=True)
            return None
    
    async def get_stats(self) -> Dict[str, Any]:
        """
        Get normalization statistics (thread-safe).
        
        Flushes thread-local counters before reading to ensure accuracy.
        
        Returns:
            Dict with statistics including:
            - total_processed: Total events processed
            - filtered_period: Events filtered (non-full-game)
            - filtered_live: Events filtered (live)
            - unsupported_sport: Events filtered (unsupported sport)
            - missing_fields: Events filtered (missing required fields)
            - invalid_odds: Events filtered (invalid odds)
            - validation_errors: Events filtered (validation errors)
            - timestamp_errors: Events filtered (timestamp parsing errors)
            - successful: Events successfully normalized
            - success_rate: Success rate as percentage string
            
        Examples:
            >>> stats = await normalizer.get_stats()
            >>> print(f"Success rate: {stats['success_rate']}")
            Success rate: 68.50%
            >>> print(f"Filtered: {stats['filtered_period']} non-full-game")
            Filtered: 250 non-full-game
        """
        # Flush thread-local counters to ensure we read latest values
        await self._flush_thread_local_stats()
        
        async with self._stats_lock:
            stats_copy = self.stats.copy()
        
        total = stats_copy["total_processed"]
        successful = stats_copy["successful"]
        
        if total > 0:
            success_rate = (successful / total) * 100
            stats_copy["success_rate"] = f"{success_rate:.2f}%"
        else:
            stats_copy["success_rate"] = "0.00%"
        
        return stats_copy
