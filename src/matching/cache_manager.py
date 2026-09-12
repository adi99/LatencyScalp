"""
Cache Manager - Stage 5 of Market Mapping Pipeline

Caches matched events to avoid repeated lookups and improve performance.

Features:
- Runtime cache (Pinnacle event_id → SideAssignment)
- Cache hit/miss tracking
- Automatic eviction of settled markets
- Daily refresh scheduler (6 AM ET)
- Unmapped event logging
"""

import asyncio
import threading
from datetime import datetime, time, timedelta, timezone
from typing import Dict, Optional, List, Set
from pathlib import Path
from zoneinfo import ZoneInfo

from src.utils.logger import get_logger

logger = get_logger(__name__)

# Eastern Time zone
ET = ZoneInfo("America/New_York")


class CacheEntry:
    """
    Single cache entry with metadata.
    
    REFACTORED: Now stores only STATIC mapping data (tickers, team codes).
    Probabilities are calculated fresh on every access using current odds.
    """
    
    def __init__(
        self,
        mapping: Dict,
        timestamp: datetime,
        cache_key: str,
        event_ticker: str,
        close_time_utc: datetime,
        match_metadata: Optional[Dict] = None,
        pinnacle_event_id: Optional[str] = None,
        pinnacle_starts_utc: Optional[datetime] = None,
    ):
        """
        Initialize cache entry.
        
        Args:
            mapping: Static mapping data (team codes -> tickers)
                Format: {
                    "team_map": {
                        "GSW": "KXNBA-26MAY11GSWMEM-GSW",
                        "MEM": "KXNBA-26MAY11GSWMEM-MEM"
                    },
                    "pinnacle_home_code": "GSW",
                    "pinnacle_away_code": "MEM"
                }
            timestamp: When this entry was cached
            cache_key: Composite cache key (sport:away:home:date)
            event_ticker: Kalshi event ticker
            close_time_utc: When markets close (for freshness checks)
            match_metadata: Static match quality fields (confidence, tier, match_score)
            pinnacle_event_id: Pinnacle event ID validated by the matcher
            pinnacle_starts_utc: Pinnacle start time validated by the matcher
        """
        self.mapping = mapping
        self.timestamp = timestamp
        self.cache_key = cache_key
        self.event_ticker = event_ticker
        self.close_time_utc = close_time_utc
        self.match_metadata = match_metadata or {}
        self.pinnacle_event_id = pinnacle_event_id
        self.pinnacle_starts_utc = pinnacle_starts_utc
        self.hit_count = 0
        self.last_accessed = timestamp
    
    def access(self):
        """Record a cache hit."""
        self.hit_count += 1
        self.last_accessed = datetime.now(ET)
    
    def age_seconds(self) -> float:
        """Get age of this entry in seconds."""
        return (datetime.now(ET) - self.timestamp).total_seconds()
    
    def is_stale(self, ttl_seconds: float) -> bool:
        """Check if entry is stale based on TTL."""
        return self.age_seconds() > ttl_seconds
    
    def is_closed(self) -> bool:
        """Check if markets have closed."""
        return datetime.now(timezone.utc) >= self.close_time_utc
    
    def to_dict(self) -> Dict:
        """Convert to dictionary for serialization."""
        return {
            "mapping": self.mapping,
            "timestamp": self.timestamp.isoformat(),
            "cache_key": self.cache_key,
            "event_ticker": self.event_ticker,
            "close_time_utc": self.close_time_utc.isoformat(),
            "match_metadata": self.match_metadata,
            "pinnacle_event_id": self.pinnacle_event_id,
            "pinnacle_starts_utc": (
                self.pinnacle_starts_utc.isoformat()
                if self.pinnacle_starts_utc is not None else None
            ),
            "hit_count": self.hit_count,
            "last_accessed": self.last_accessed.isoformat()
        }


class CacheManager:
    """
    Manage runtime cache for market mapping results.
    
    REFACTORED ARCHITECTURE:
    - Cache key: Composite (sport:away_code:home_code:date) - based on game identity
    - Cache value: Static mapping (team codes -> tickers) - NO probabilities
    - Probabilities: Calculated fresh on every access using current odds
    
    This separates static data (mappings) from dynamic data (odds/probabilities).
    
    Features:
    - O(1) lookup by composite key
    - Lazy eviction on access (checks staleness/closed status)
    - Atomic refresh with index swap
    - Statistics tracking
    - Unmapped event logging with size limit
    """
    
    def __init__(
        self,
        market_index,
        normalizer,
        matcher,
        assigner,
        cache_ttl_hours: int = 24,
        refresh_time: time = time(6, 0),  # 6 AM ET
        unmapped_log_path: Optional[str] = None,
        max_unmapped_events: int = 1000
    ):
        """
        Initialize cache manager.
        
        Args:
            market_index: KalshiMarketIndex instance
            normalizer: PinnacleNormalizer instance
            matcher: MarketMatcher instance
            assigner: SideAssigner instance
            cache_ttl_hours: Cache entry TTL in hours (default: 24)
            refresh_time: Daily refresh time in ET (default: 6 AM)
            unmapped_log_path: Path to unmapped events log file
            max_unmapped_events: Max unmapped events to track (prevents memory leak)
        """
        self.market_index = market_index
        self.normalizer = normalizer
        self.matcher = matcher
        self.assigner = assigner
        
        # Cache configuration
        self.cache_ttl_hours = cache_ttl_hours
        self.cache_ttl_seconds = cache_ttl_hours * 3600
        self.refresh_time = refresh_time
        self.unmapped_log_path = unmapped_log_path or "logs/unmapped_events.log"
        self.max_unmapped_events = max_unmapped_events
        
        # Runtime cache: composite_key → CacheEntry
        # Key format: "sport:away_code:home_code:date"
        self.cache: Dict[str, CacheEntry] = {}
        
        # Settled markets (to evict) - now uses composite keys
        self.settled_markets: Set[str] = set()
        
        # Statistics
        self.stats = {
            "cache_hits": 0,
            "cache_misses": 0,
            "cache_evictions": 0,
            "cache_stale_evictions": 0,
            "cache_closed_evictions": 0,
            "pipeline_successes": 0,
            "pipeline_failures": 0,
            "unmapped_events": 0,
            "daily_refreshes": 0
        }
        
        # Background tasks
        self._refresh_task: Optional[asyncio.Task] = None
        self._eviction_task: Optional[asyncio.Task] = None
        
        # Lock for atomic refresh
        self._refresh_lock = asyncio.Lock()

        # Protect cache dict mutations and check-then-act lookups
        self._cache_lock = threading.RLock()
        # Tasks return assignments, so only identical event/odds snapshots may share one.
        self._inflight: Dict[tuple, asyncio.Task] = {}
        # Pinnacle event_id -> composite cache key
        self._event_id_to_cache_key: Dict[str, str] = {}
        
        logger.info(
            f"Initialized CacheManager (REFACTORED) with TTL={cache_ttl_hours}h, "
            f"refresh_time={refresh_time.strftime('%H:%M')} ET, "
            f"max_unmapped={max_unmapped_events}"
        )
    
    async def start(self):
        """Start background tasks."""
        logger.info("Starting CacheManager background tasks")
        
        # Start daily refresh scheduler
        self._refresh_task = asyncio.create_task(self._daily_refresh_loop())
        
        # Start eviction scheduler (every hour)
        self._eviction_task = asyncio.create_task(self._eviction_loop())
        
        logger.info("CacheManager background tasks started")
    
    async def warm_cache(self):
        """
        Pre-populate cache with today's games.
        
        This reduces latency during startup by caching mappings for
        all games scheduled for today.
        
        Should be called after start() during bot initialization.
        """
        logger.info("Starting cache warming for today's games")
        
        try:
            # Get today's events from market index
            todays_events = self.market_index.get_todays_events()
            
            if not todays_events:
                logger.info("No events found for today, cache warming skipped")
                return
            
            logger.info(f"Found {len(todays_events)} events for today, warming cache...")
            
            warmed = 0
            failed = 0
            
            # Create mock Pinnacle events for each game
            for event_info in todays_events:
                try:
                    # Build a minimal normalized event for cache key generation
                    # We don't need full pipeline, just the mapping
                    from .team_aliases import get_team_code
                    from .ticker_utils import extract_team_codes_from_event_ticker
                    
                    event_ticker = event_info['event_ticker']
                    game_date = event_info['game_date_et']
                    series = event_info['series']
                    tickers = event_info['tickers']
                    
                    # Extract team codes from event ticker
                    result = extract_team_codes_from_event_ticker(
                        event_ticker,
                        market_tickers=tickers
                    )
                    
                    away_code = result.away_code
                    home_code = result.home_code
                    
                    if not away_code or not home_code:
                        logger.debug(f"Could not extract team codes from {event_ticker}")
                        failed += 1
                        continue
                    
                    # Build cache key using the same order-independent format
                    # as live lookups, including game_number for doubleheaders.
                    game_number = event_info.get("game_number", 1)
                    team1, team2 = sorted([away_code, home_code])
                    cache_key = f"{series}:{team1}:{team2}:{game_date}:{game_number}"
                    
                    with self._cache_lock:
                        if cache_key in self.cache:
                            logger.debug(f"Event {event_ticker} already cached")
                            continue
                    
                    # Build mapping
                    team_map = {}
                    for ticker in tickers:
                        # Extract suffix (team code)
                        from .ticker_utils import extract_ticker_suffix
                        suffix = extract_ticker_suffix(ticker)
                        if suffix:
                            team_map[suffix] = ticker
                    
                    if len(team_map) < 2:
                        logger.debug(f"Insufficient tickers for {event_ticker}")
                        failed += 1
                        continue
                    
                    # Get close time from first ticker
                    first_ticker = tickers[0]
                    metadata = self.market_index.get_market_metadata(first_ticker)
                    
                    if not metadata:
                        logger.debug(f"No metadata for {first_ticker}")
                        failed += 1
                        continue
                    
                    close_time_utc = metadata['close_time_utc']
                    
                    # Build static mapping
                    mapping = {
                        "team_map": team_map,
                        "pinnacle_home_code": home_code,
                        "pinnacle_away_code": away_code
                    }
                    
                    # Create cache entry
                    entry = CacheEntry(
                        mapping=mapping,
                        timestamp=datetime.now(ET),
                        cache_key=cache_key,
                        event_ticker=event_ticker,
                        close_time_utc=close_time_utc
                    )
                    
                    with self._cache_lock:
                        if cache_key in self.cache:
                            continue
                        self.cache[cache_key] = entry
                    warmed += 1
                    
                    logger.debug(f"Warmed cache for {event_ticker}: {away_code} vs {home_code}")
                    
                except Exception as e:
                    logger.debug(f"Failed to warm cache for event: {e}")
                    failed += 1
                    continue
            
            logger.info(
                f"Cache warming complete: {warmed} events cached, {failed} failed"
            )
            
        except Exception as e:
            logger.error(f"Error during cache warming: {e}", exc_info=True)
    
    async def stop(self):
        """Stop background tasks."""
        logger.info("Stopping CacheManager background tasks")
        
        if self._refresh_task:
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass
        
        if self._eviction_task:
            self._eviction_task.cancel()
            try:
                await self._eviction_task
            except asyncio.CancelledError:
                pass
        
        logger.info("CacheManager background tasks stopped")
    
    async def get_or_create(
        self,
        pinnacle_event: Dict
    ) -> Optional[Dict]:
        """
        Get cached mapping and build fresh assignment with current odds.
        
        REFACTORED: Separates static mapping (cached) from dynamic probabilities (fresh).
        
        Flow:
        1. Normalize event to get team codes and current odds
        2. Build composite cache key from game identity
        3. Check cache for mapping
           - HIT: Use cached mapping + fresh probabilities
           - MISS: Run full pipeline, cache mapping
        4. Return complete assignment with fresh probabilities
        
        Args:
            pinnacle_event: Raw Pinnacle event from WebSocket
            
        Returns:
            SideAssignment dict with FRESH probabilities or None if pipeline fails
        """
        # Stage 2: Normalize to get team info and current odds
        normalized = await self.normalizer.normalize(pinnacle_event)
        
        if not normalized:
            logger.debug("Normalization failed, cannot process event")
            return None
        
        # Build composite cache key from game identity
        cache_keys = self._cache_lookup_keys(normalized)

        if not cache_keys:
            logger.warning("Failed to build cache key, running pipeline without cache")
            return await self._run_pipeline_from_normalized(normalized)

        primary_cache_key = cache_keys[0]
        inflight_key = self._build_inflight_key(primary_cache_key, normalized)
        inflight_task: Optional[asyncio.Task] = None
        with self._cache_lock:
            for cache_key in cache_keys:
                assignment = self._get_valid_cached_assignment(cache_key, normalized)
                if assignment is not None:
                    if cache_key != primary_cache_key:
                        self._migrate_cache_key_unlocked(cache_key, primary_cache_key)
                    return assignment

            inflight_task = self._inflight.get(inflight_key)
            if inflight_task is None:
                inflight_task = asyncio.create_task(
                    self._run_pipeline_and_cache(primary_cache_key, normalized)
                )
                self._inflight[inflight_key] = inflight_task

        try:
            return await inflight_task
        finally:
            with self._cache_lock:
                if self._inflight.get(inflight_key) is inflight_task:
                    del self._inflight[inflight_key]

    @staticmethod
    def _event_identity(normalized: Dict) -> tuple:
        """Return the source identity; a team/date alias alone is not identity."""
        event_id = normalized.get("event_id")
        starts = normalized.get("starts_utc")
        if not isinstance(starts, datetime) or starts.utcoffset() is None:
            starts = None
        else:
            starts = starts.astimezone(timezone.utc)
        return (str(event_id) if event_id is not None else None, starts)

    def _build_inflight_key(self, cache_key: str, normalized: Dict) -> tuple:
        """Do not share the first caller's assignment with different odds or roles."""
        event_id, starts = self._event_identity(normalized)
        return (
            cache_key,
            event_id or object(),  # Unknown source identities must not coalesce.
            starts,
            normalized["home_name_cleaned"],
            normalized["away_name_cleaned"],
            normalized["fair_home_prob"],
            normalized["fair_away_prob"],
            normalized.get("is_three_way_market", False),
            normalized.get("fair_draw_prob"),
        )

    def _get_valid_cached_assignment(
        self,
        cache_key: str,
        normalized: Dict,
    ) -> Optional[Dict]:
        """Return a hit only for the source event/start previously matched."""
        if cache_key not in self.cache:
            return None

        entry = self.cache[cache_key]

        if entry.is_stale(self.cache_ttl_seconds):
            logger.debug(f"Cache entry stale (age={entry.age_seconds():.1f}s), evicting")
            self._invalidate_unlocked(cache_key)
            self.stats["cache_stale_evictions"] += 1
            return None

        if entry.is_closed():
            logger.debug(f"Markets closed for {cache_key}, evicting")
            self._invalidate_unlocked(cache_key)
            self.stats["cache_closed_evictions"] += 1
            return None

        event_id, starts = self._event_identity(normalized)
        if (
            not event_id
            or starts is None
            or entry.pinnacle_event_id != event_id
            or entry.pinnacle_starts_utc != starts
        ):
            # Includes warmed/legacy entries without a validated Pinnacle identity.
            # Let the matcher resolve start-time ambiguity; never infer a new binding
            # from the shared teams/date/default-game-1 cache alias.
            logger.debug("Cache identity/start mismatch for %s; rematching", cache_key)
            self._invalidate_unlocked(cache_key)
            return None

        assignment = self._build_assignment_from_cache(entry, normalized)
        if assignment:
            entry.access()
            self.stats["cache_hits"] += 1
            logger.debug(
                f"Cache HIT for {cache_key} "
                f"(age={entry.age_seconds():.1f}s, hits={entry.hit_count})"
            )
            return assignment

        logger.warning(
            f"Cached mapping for {cache_key} could not be safely rebuilt "
            "with current Pinnacle team roles; evicting and rerunning pipeline"
        )
        self._invalidate_unlocked(cache_key)
        return None

    async def _run_pipeline_and_cache(
        self,
        cache_key: str,
        normalized: Dict,
    ) -> Optional[Dict]:
        """Run the pipeline once and store the mapping for concurrent waiters."""
        self.stats["cache_misses"] += 1
        logger.debug(f"Cache MISS for {cache_key}, running pipeline")

        assignment = await self._run_pipeline_from_normalized(normalized)
        if not assignment:
            return None

        with self._cache_lock:
            existing = self._get_valid_cached_assignment(cache_key, normalized)
            if existing is not None:
                return existing
            self._add_to_cache_unlocked(cache_key, assignment, normalized)

        return assignment
    
    def _resolve_team_code_for_cache(
        self,
        name: str,
        sport: str,
        *,
        legacy_participant_codes: bool = False,
        team_map: Optional[Dict[str, str]] = None,
    ) -> Optional[str]:
        """Resolve a cache key or team-map code for a participant or team."""
        from .team_aliases import get_team_code
        from .individual_sports import (
            legacy_player_cache_code,
            participant_cache_code,
            participant_code_aliases,
        )

        alias_code = get_team_code(name, sport)
        if alias_code:
            return alias_code

        if team_map is not None:
            available = set(team_map.keys())
            for code in participant_code_aliases(name):
                if code in available:
                    return code

        if legacy_participant_codes:
            return legacy_player_cache_code(name)
        return participant_cache_code(name)

    def _cache_lookup_keys(self, normalized: Dict) -> List[str]:
        """Return primary and legacy cache keys for participant-based sports."""
        keys: List[str] = []
        primary = self._build_cache_key(normalized)
        if primary:
            keys.append(primary)

        legacy = self._build_cache_key(
            normalized,
            legacy_participant_codes=True,
        )
        if legacy and legacy not in keys:
            keys.append(legacy)
        return keys

    def _migrate_cache_key_unlocked(
        self,
        legacy_cache_key: str,
        primary_cache_key: str,
    ) -> None:
        """Move a legacy participant cache entry onto the current key format."""
        if legacy_cache_key == primary_cache_key:
            return
        if primary_cache_key in self.cache:
            self._invalidate_unlocked(legacy_cache_key)
            return

        entry = self.cache.pop(legacy_cache_key, None)
        if entry is None:
            return

        entry.cache_key = primary_cache_key
        self.cache[primary_cache_key] = entry
        if entry.pinnacle_event_id:
            self._event_id_to_cache_key[entry.pinnacle_event_id] = primary_cache_key
        logger.debug(
            "Migrated participant cache entry from %s to %s",
            legacy_cache_key,
            primary_cache_key,
        )

    def _build_cache_key(
        self,
        normalized: Dict,
        *,
        legacy_participant_codes: bool = False,
    ) -> Optional[str]:
        """
        Build composite cache key from game identity.
        
        REFACTORED: Uses SORTED team codes for order-independent caching.
        
        Key format: "sport:team1:team2:date:game_number"
        where team1 < team2 alphabetically.
        
        This ensures same game = same key, regardless of:
        - Pinnacle's home/away designation changes
        - Data inconsistencies between sources
        - Neutral site games where home/away is arbitrary
        
        Args:
            normalized: Normalized event from Stage 2
            
        Returns:
            Composite key string or None if can't build
            
        Examples:
            >>> # Warriors vs Lakers - same key regardless of home/away
            >>> # Pinnacle says: GSW (home) vs LAL (away)
            >>> _build_cache_key(...)  # Returns "KXNBA:GSW:LAL:2026-05-11:1"
            >>> 
            >>> # Later, Pinnacle says: GSW (away) vs LAL (home)
            >>> _build_cache_key(...)  # Returns "KXNBA:GSW:LAL:2026-05-11:1" (same!)
        """
        try:
            sport = normalized["sport"]
            home_name = normalized["home_name_cleaned"]
            away_name = normalized["away_name_cleaned"]
            game_date = normalized["game_date_et"]
            game_number = normalized.get("game_number", 1)

            home_code = self._resolve_team_code_for_cache(
                home_name,
                sport,
                legacy_participant_codes=legacy_participant_codes,
            )
            away_code = self._resolve_team_code_for_cache(
                away_name,
                sport,
                legacy_participant_codes=legacy_participant_codes,
            )
            
            if not home_code or not away_code:
                logger.debug(f"Cannot build cache key: missing team codes for {home_name} vs {away_name}")
                return None
            
            # CRITICAL FIX: Sort team codes for order-independent key
            # This prevents cache misses when Pinnacle changes home/away designation
            team1, team2 = sorted([away_code, home_code])
            
            # Build composite key: sport:team1:team2:date:game_number
            key = f"{sport}:{team1}:{team2}:{game_date}:{game_number}"
            
            logger.debug(
                f"Built cache key: {key} "
                f"(from {away_code} away, {home_code} home)"
            )
            
            return key
            
        except Exception as e:
            logger.error(f"Error building cache key: {e}", exc_info=True)
            return None
    
    def _build_assignment_from_cache(
        self,
        entry: CacheEntry,
        normalized: Dict
    ) -> Optional[Dict]:
        """
        Build assignment using cached mapping + fresh probabilities.
        
        This is the key optimization: we reuse the static mapping but
        calculate probabilities from current odds.
        
        Args:
            entry: Cached entry with mapping
            normalized: Normalized event with FRESH odds
            
        Returns:
            Complete assignment dict with fresh probabilities
        """
        mapping = entry.mapping
        team_map = mapping.get("team_map", {})

        sport = normalized["sport"]
        current_home_code = self._resolve_team_code_for_cache(
            normalized["home_name_cleaned"],
            sport,
            team_map=team_map,
        )
        current_away_code = self._resolve_team_code_for_cache(
            normalized["away_name_cleaned"],
            sport,
            team_map=team_map,
        )

        if not current_home_code or not current_away_code:
            logger.warning(
                f"Cannot rebuild cached assignment for {entry.cache_key}: "
                f"missing current team codes for "
                f"{normalized.get('away_name_cleaned')} vs {normalized.get('home_name_cleaned')}"
            )
            return None

        if current_home_code == current_away_code:
            logger.warning(
                f"Cannot rebuild cached assignment for {entry.cache_key}: "
                f"current home/away resolve to same code {current_home_code}"
            )
            return None

        missing_codes = [
            code for code in (current_home_code, current_away_code)
            if code not in team_map
        ]
        if missing_codes:
            logger.warning(
                f"Cannot rebuild cached assignment for {entry.cache_key}: "
                f"cached team map missing current codes {missing_codes}; "
                f"available={list(team_map.keys())}"
            )
            return None

        # Extract fresh probabilities from the current event and bind them to
        # current team identity, not the role stored when this entry was cached.
        fresh_home_prob = normalized["fair_home_prob"]
        fresh_away_prob = normalized["fair_away_prob"]
        is_three_way = normalized.get("is_three_way_market", False)

        team_assignments = {
            current_home_code: {
                "ticker": team_map[current_home_code],
                "fair_prob": fresh_home_prob,  # FRESH for current home team
                "pinnacle_role": "home"
            },
            current_away_code: {
                "ticker": team_map[current_away_code],
                "fair_prob": fresh_away_prob,  # FRESH for current away team
                "pinnacle_role": "away"
            }
        }

        if is_three_way:
            if "TIE" not in team_map:
                logger.warning(
                    f"Cannot rebuild cached 3-way assignment for {entry.cache_key}: "
                    f"cached team map missing TIE; available={list(team_map.keys())}"
                )
                return None

            if "fair_draw_prob" not in normalized:
                logger.warning(
                    f"Cannot rebuild cached 3-way assignment for {entry.cache_key}: "
                    "normalized event missing fair_draw_prob"
                )
                return None

            team_assignments["TIE"] = {
                "ticker": team_map["TIE"],
                "fair_prob": normalized["fair_draw_prob"],  # FRESH draw probability
                "pinnacle_role": "draw"
            }
        
        # Build complete assignment dict
        assignment = {
            "team_assignments": team_assignments,
            "event_ticker": entry.event_ticker,
            "team_codes": list(team_assignments.keys()),
        }
        assignment.update(entry.match_metadata)
        
        logger.debug(
            f"Built assignment from cache: {current_home_code}@{fresh_home_prob:.4f}, "
            f"{current_away_code}@{fresh_away_prob:.4f}"
        )
        
        return assignment
    
    async def _run_pipeline_from_normalized(self, normalized: Dict) -> Optional[Dict]:
        """
        Run the matching and assignment pipeline from normalized event.
        
        Stages:
        1. Match to Kalshi markets (Stage 3)
        2. Assign YES/NO sides (Stage 4)
        
        Args:
            normalized: Normalized event from Stage 2
            
        Returns:
            SideAssignment dict or None
        """
        try:
            # Stage 3: Match
            match_result = await self.matcher.match(normalized)
            if not match_result:
                self.stats["pipeline_failures"] += 1
                self.stats["unmapped_events"] += 1
                await self._log_unmapped_event_from_normalized(normalized)
                return None
            
            # Stage 4: Assign sides
            assignment = self.assigner.assign(match_result, normalized)
            if not assignment:
                self.stats["pipeline_failures"] += 1
                return None
            
            # Convert to dict and add match metadata
            assignment_dict = assignment.to_dict()
            assignment_dict['confidence'] = match_result.confidence
            assignment_dict['tier'] = match_result.tier
            assignment_dict['match_score'] = match_result.score if hasattr(match_result, 'score') else None
            
            self.stats["pipeline_successes"] += 1
            
            # Get team codes for logging
            home = assignment.get_pinnacle_home_assignment()
            away = assignment.get_pinnacle_away_assignment()
            
            logger.debug(
                f"Pipeline SUCCESS: "
                f"{home['team_code']} vs {away['team_code']}"
            )
            
            return assignment_dict
            
        except Exception as e:
            self.stats["pipeline_failures"] += 1
            logger.error(f"Pipeline error: {e}", exc_info=True)
            return None
    
    def _add_to_cache(self, cache_key: str, assignment: Dict, normalized: Dict):
        """Add mapping to cache under lock."""
        with self._cache_lock:
            self._add_to_cache_unlocked(cache_key, assignment, normalized)

    def _add_to_cache_unlocked(self, cache_key: str, assignment: Dict, normalized: Dict):
        """
        Add mapping to cache (NOT probabilities).
        
        REFACTORED: Caches only static mapping data.
        
        Args:
            cache_key: Composite cache key
            assignment: Complete assignment dict (we extract mapping from this)
            normalized: Normalized event (for close time)
        """
        try:
            # Extract static mapping from assignment
            team_assignments = assignment.get('team_assignments', {})
            
            # Build team_map: team_code -> ticker
            team_map = {}
            pinnacle_home_code = None
            pinnacle_away_code = None
            
            for team_code, data in team_assignments.items():
                team_map[team_code] = data['ticker']
                
                if data.get('pinnacle_role') == 'home':
                    pinnacle_home_code = team_code
                elif data.get('pinnacle_role') == 'away':
                    pinnacle_away_code = team_code
            
            if not pinnacle_home_code or not pinnacle_away_code:
                logger.error("Failed to extract team codes from assignment")
                return
            
            # Build static mapping (NO probabilities!)
            mapping = {
                "team_map": team_map,
                "pinnacle_home_code": pinnacle_home_code,
                "pinnacle_away_code": pinnacle_away_code
            }
            
            # Get close time from market metadata
            event_ticker = assignment.get('event_ticker')
            if not event_ticker:
                logger.error("Assignment missing event_ticker")
                return
            
            # Get first ticker to look up close time
            first_ticker = list(team_map.values())[0]
            metadata = self.market_index.get_market_metadata(first_ticker)
            
            if not metadata:
                logger.warning(f"No metadata for ticker {first_ticker}, using default close time")
                # Default: 24 hours from now
                close_time_utc = datetime.now(timezone.utc) + timedelta(hours=24)
            else:
                close_time_utc = metadata['close_time_utc']

            match_metadata = {
                key: assignment[key]
                for key in ("confidence", "tier", "match_score")
                if key in assignment
            }
            pinnacle_event_id, pinnacle_starts_utc = self._event_identity(normalized)
            
            # Create cache entry
            entry = CacheEntry(
                mapping=mapping,
                timestamp=datetime.now(ET),
                cache_key=cache_key,
                event_ticker=event_ticker,
                close_time_utc=close_time_utc,
                match_metadata=match_metadata,
                pinnacle_event_id=pinnacle_event_id,
                pinnacle_starts_utc=pinnacle_starts_utc,
            )
            
            self.cache[cache_key] = entry
            if pinnacle_event_id:
                self._event_id_to_cache_key[pinnacle_event_id] = cache_key
            
            logger.debug(
                f"Cached mapping for {cache_key}: "
                f"{pinnacle_home_code} vs {pinnacle_away_code} "
                f"(closes {close_time_utc.strftime('%Y-%m-%d %H:%M UTC')})"
            )
            
        except Exception as e:
            logger.error(f"Error adding to cache: {e}", exc_info=True)
    
    def invalidate(self, cache_key: str) -> bool:
        """
        Invalidate (remove) a cache entry by composite cache key.
        
        Args:
            cache_key: Composite cache key to invalidate
                      (sport:team1:team2:date:game_number), where team1
                      and team2 are sorted alphabetically

        Returns:
            True if an entry was removed, False otherwise
        """
        with self._cache_lock:
            return self._invalidate_unlocked(cache_key)

    def invalidate_by_pinnacle_event_id(self, event_id: str) -> bool:
        """
        Invalidate a cache entry using a Pinnacle event ID.

        Returns:
            True if an entry was removed, False if no mapping was found
        """
        with self._cache_lock:
            cache_key = self._event_id_to_cache_key.get(str(event_id))
            if not cache_key:
                return False
            return self._invalidate_unlocked(cache_key)

    def invalidate_entry(self, cache_key_or_event_id: str) -> bool:
        """
        Invalidate by composite cache key or Pinnacle event ID.
        """
        with self._cache_lock:
            key = str(cache_key_or_event_id)
            cache_key = self._event_id_to_cache_key.get(key)
            if cache_key is None and key in self.cache:
                cache_key = key
            if cache_key is None:
                return False
            return self._invalidate_unlocked(cache_key)

    def _invalidate_unlocked(self, cache_key: str) -> bool:
        if cache_key in self.cache:
            entry = self.cache[cache_key]
            if entry.pinnacle_event_id:
                self._event_id_to_cache_key.pop(entry.pinnacle_event_id, None)
            del self.cache[cache_key]
            self.stats["cache_evictions"] += 1
            logger.debug(f"Invalidated cache entry for {cache_key}")
            return True
        return False
    
    def mark_settled(
        self,
        sport: str,
        away_code: str,
        home_code: str,
        game_date: str,
        game_number: int = 1
    ):
        """
        Mark a game as settled (will be evicted on next access).
        
        REFACTORED: Uses sorted team codes to match cache key format.
        
        Args:
            sport: Sport series (e.g., "KXNBA")
            away_code: Away team code (e.g., "GSW")
            home_code: Home team code (e.g., "LAL")
            game_date: Game date in ET (YYYY-MM-DD)
            
        Note:
            Team codes are sorted alphabetically to match the cache key format,
            so the order of away_code and home_code doesn't matter.
        """
        # Sort team codes to match cache key format
        team1, team2 = sorted([away_code, home_code])
        cache_key = f"{sport}:{team1}:{team2}:{game_date}:{game_number}"
        
        with self._cache_lock:
            self.settled_markets.add(cache_key)
        logger.debug(f"Marked {cache_key} as settled")
    
    def evict_stale_entries(self):
        """
        Evict stale cache entries.

        Eviction criteria:
        1. Marked as settled
        2. Age > cache_ttl_hours (checked lazily on access)
        """
        # Only evict settled markets (age checked lazily)
        with self._cache_lock:
            to_evict = [
                cache_key
                for cache_key in self.settled_markets
                if cache_key in self.cache
            ]

            for cache_key in to_evict:
                self._invalidate_unlocked(cache_key)
                self.settled_markets.discard(cache_key)
        
        if to_evict:
            logger.info(f"Evicted {len(to_evict)} settled cache entries")
        
        return len(to_evict)
    
    async def _eviction_loop(self):
        """Background task to evict stale entries every hour."""
        while True:
            try:
                # Wait 1 hour
                await asyncio.sleep(3600)
                
                # Evict stale entries
                evicted = self.evict_stale_entries()
                
                logger.debug(f"Eviction loop: evicted {evicted} entries")
                
            except asyncio.CancelledError:
                logger.info("Eviction loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error in eviction loop: {e}", exc_info=True)
                await asyncio.sleep(60)  # Wait 1 minute before retry
    
    async def refresh_market_index(self):
        """
        Refresh the Kalshi market index with atomic swap.
        
        REFACTORED: Uses atomic swap to prevent race conditions.
        
        This rebuilds the index with latest markets from Kalshi.
        During rebuild, old index and cache remain active.
        After rebuild completes, we atomically swap to new index and clear cache.
        """
        async with self._refresh_lock:
            try:
                logger.info("Starting market index refresh (atomic)")
                
                # Build new index (old index still active)
                await self.market_index.build_index()
                
                # Atomic swap: Clear cache after index is ready
                with self._cache_lock:
                    old_size = len(self.cache)
                    self.cache.clear()
                    self.settled_markets.clear()
                    self._inflight.clear()
                    self._event_id_to_cache_key.clear()
                
                self.stats["daily_refreshes"] += 1
                
                logger.info(
                    f"Market index refresh complete (atomic). "
                    f"Cleared {old_size} cache entries. "
                    f"New index size: {len(self.market_index.composite_lookup)} markets"
                )
                
            except Exception as e:
                logger.error(f"Error refreshing market index: {e}", exc_info=True)
    
    async def _daily_refresh_loop(self):
        """Background task to refresh market index daily at refresh_time."""
        while True:
            try:
                # Calculate time until next refresh
                now = datetime.now(ET)
                target = now.replace(
                    hour=self.refresh_time.hour,
                    minute=self.refresh_time.minute,
                    second=0,
                    microsecond=0
                )
                
                # If target is in the past today, schedule for tomorrow
                if target <= now:
                    target += timedelta(days=1)
                
                wait_seconds = (target - now).total_seconds()
                
                logger.info(
                    f"Next market index refresh scheduled for {target.strftime('%Y-%m-%d %H:%M:%S')} ET "
                    f"(in {wait_seconds/3600:.1f} hours)"
                )
                
                # Wait until refresh time
                await asyncio.sleep(wait_seconds)
                
                # Refresh
                await self.refresh_market_index()
                
            except asyncio.CancelledError:
                logger.info("Daily refresh loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error in daily refresh loop: {e}", exc_info=True)
                await asyncio.sleep(3600)  # Wait 1 hour before retry
    
    async def _log_unmapped_event_from_normalized(self, normalized: Dict):
        """
        Log an unmapped event to file.
        
        Args:
            normalized: Normalized event
        """
        try:
            # Ensure log directory exists
            log_path = Path(self.unmapped_log_path)
            log_path.parent.mkdir(parents=True, exist_ok=True)
            
            # Format log entry
            timestamp = datetime.now(ET).isoformat()
            event_id = normalized.get("event_id", "unknown")
            sport = normalized.get("sport", "unknown")
            home = normalized.get("home_name_cleaned", "unknown")
            away = normalized.get("away_name_cleaned", "unknown")
            date = normalized.get("game_date_et", "unknown")
            
            log_entry = (
                f"{timestamp} | Event {event_id} | {sport} | "
                f"{home} vs {away} | {date}\n"
            )
            
            # Append to log file
            with open(log_path, "a", encoding="utf-8") as f:
                f.write(log_entry)
            
            logger.debug(f"Logged unmapped event {event_id} to {self.unmapped_log_path}")
            
            # Limit unmapped events in matcher to prevent memory leak
            if hasattr(self.matcher, 'unmapped_events'):
                if len(self.matcher.unmapped_events) > self.max_unmapped_events:
                    # Keep only most recent half
                    self.matcher.unmapped_events = self.matcher.unmapped_events[-self.max_unmapped_events // 2:]
                    logger.info(f"Trimmed unmapped_events list to {len(self.matcher.unmapped_events)} entries")
            
        except Exception as e:
            logger.error(f"Error logging unmapped event: {e}", exc_info=True)
    
    def get_stats(self) -> Dict:
        """
        Get cache statistics.
        
        Returns:
            Dict with statistics
        """
        total_requests = self.stats["cache_hits"] + self.stats["cache_misses"]
        
        if total_requests == 0:
            hit_rate = "0.00%"
        else:
            hit_rate = f"{self.stats['cache_hits'] / total_requests * 100:.2f}%"
        
        total_pipeline = self.stats["pipeline_successes"] + self.stats["pipeline_failures"]
        
        if total_pipeline == 0:
            success_rate = "0.00%"
        else:
            success_rate = f"{self.stats['pipeline_successes'] / total_pipeline * 100:.2f}%"
        
        with self._cache_lock:
            cache_size = len(self.cache)
            settled_count = len(self.settled_markets)

        return {
            **self.stats,
            "cache_size": cache_size,
            "settled_markets": settled_count,
            "hit_rate": hit_rate,
            "success_rate": success_rate,
            "total_requests": total_requests,
            "eviction_breakdown": {
                "total": self.stats["cache_evictions"],
                "stale": self.stats["cache_stale_evictions"],
                "closed": self.stats["cache_closed_evictions"]
            }
        }
    
    def reset_stats(self):
        """Reset statistics counters (keeps cache)."""
        for key in self.stats:
            self.stats[key] = 0
    
    def clear_cache(self):
        """Clear all cache entries."""
        with self._cache_lock:
            old_size = len(self.cache)
            self.cache.clear()
            self.settled_markets.clear()
            self._inflight.clear()
            self._event_id_to_cache_key.clear()
        logger.info(f"Cleared cache ({old_size} entries)")
    
    def get_cache_entries(self) -> List[Dict]:
        """
        Get all cache entries for inspection.
        
        Returns:
            List of cache entry dicts
        """
        with self._cache_lock:
            return [entry.to_dict() for entry in self.cache.values()]
