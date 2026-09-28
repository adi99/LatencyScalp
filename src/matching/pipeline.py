"""
Market Matching Pipeline - Orchestrates all 5 stages

This module provides the complete pipeline for matching Pinnacle events to Kalshi markets:
- Stage 1: Market Index (build at startup)
- Stage 2: Pinnacle Event Normalization
- Stage 3: Three-Tier Matching Cascade
- Stage 4: YES/NO Side Assignment
- Stage 5: Caching & Maintenance

Usage:
    # Initialize pipeline
    pipeline = MarketMappingPipeline(kalshi_client)
    await pipeline.initialize()
    
    # Start background tasks (eviction, daily refresh)
    await pipeline.start()
    
    # Process Pinnacle events
    async def on_pinnacle_message(message):
        assignment = await pipeline.process(message)
        if assignment:
            await calculate_edge_and_trade(assignment)
    
    # Shutdown
    await pipeline.stop()

Performance:
    - Cache hit: <1 μs
    - Cache miss: ~10 ms (runs Stages 2-4)
    - Typical hit rate: 85-95%

Author: LatencyScalp Team
Date: 2026-05-13
"""

import asyncio
import logging
from datetime import time, datetime, timezone
from typing import Dict, Optional, List, TYPE_CHECKING
from dataclasses import dataclass

from src.matching.market_index import KalshiMarketIndex
from src.matching.normalizer import PinnacleNormalizer
from src.matching.matcher import MarketMatcher
from src.matching.side_assigner import SideAssigner
from src.matching.cache_manager import CacheManager

# Type checking imports (avoid circular imports)
if TYPE_CHECKING:
    from src.kalshi import KalshiAsyncClient

logger = logging.getLogger(__name__)


@dataclass
class PipelineConfig:
    """Configuration for the matching pipeline."""
    
    # Cache settings
    cache_ttl_hours: int = 24
    refresh_time: time = time(6, 0)  # 6 AM ET
    unmapped_log_path: str = "logs/unmapped_events.log"
    
    # Matching settings
    fuzzy_high_threshold: int = 85
    fuzzy_medium_threshold: int = 70
    
    # Normalization settings
    devig_method: str = "multiplicative"

    # Optional deployment-specific series subset. Keeping this at None retains
    # the complete index for library callers, while the bot can avoid querying
    # leagues its Pinnodds feed is not configured to monitor.
    series_tickers: Optional[List[str]] = None
    
    # Memory management
    max_unmapped_events: int = 1000  # Prevent memory leak from unbounded growth
    
    # Timeout settings
    process_timeout_seconds: float = 10.0  # Timeout for process() calls
    
    # Circuit breaker settings
    circuit_breaker_enabled: bool = True
    circuit_breaker_failure_threshold: int = 10  # Open circuit after N consecutive failures
    circuit_breaker_recovery_timeout: float = 60.0  # Try to close circuit after N seconds
    circuit_breaker_success_threshold: int = 3  # Close circuit after N consecutive successes


class MarketMappingPipeline:
    """
    Complete matching pipeline orchestrator.
    
    Manages all 5 stages:
    1. Market Index (build at startup)
    2. Normalization (clean Pinnacle data)
    3. Matching (find Kalshi markets)
    4. Side Assignment (assign probabilities)
    5. Caching (optimize performance)
    
    Attributes:
        kalshi_client: Kalshi API client
        config: Pipeline configuration
        market_index: Stage 1 - Market index
        normalizer: Stage 2 - Event normalizer
        matcher: Stage 3 - Market matcher
        assigner: Stage 4 - Side assigner
        cache_manager: Stage 5 - Cache manager
        _initialized: Whether pipeline is initialized
        _started: Whether background tasks are running
    """
    
    def __init__(
        self,
        kalshi_client: "KalshiAsyncClient",
        config: Optional[PipelineConfig] = None
    ):
        """
        Initialize pipeline components.
        
        Args:
            kalshi_client: Kalshi API client for market data
            config: Pipeline configuration (uses defaults if None)
            
        Raises:
            ValueError: If kalshi_client is None or invalid
        """
        # Validate kalshi_client
        if kalshi_client is None:
            raise ValueError("kalshi_client cannot be None")
        
        # Basic validation: check if client has required methods
        required_methods = ['get_markets']
        for method in required_methods:
            if not hasattr(kalshi_client, method):
                raise ValueError(
                    f"kalshi_client missing required method '{method}'. "
                    f"Expected a valid KalshiAsyncClient instance."
                )
        
        self.kalshi_client: "KalshiAsyncClient" = kalshi_client
        self.config = config or PipelineConfig()
        
        # Stage 1: Market Index
        self.market_index = KalshiMarketIndex(
            kalshi_client,
            supported_series=self.config.series_tickers,
        )
        
        # Stage 2: Normalizer
        self.normalizer = PinnacleNormalizer(
            devig_method=self.config.devig_method
        )
        
        # Stage 3: Matcher (initialized after market index is built)
        self.matcher: Optional[MarketMatcher] = None
        
        # Stage 4: Side Assigner
        self.assigner = SideAssigner()
        
        # Stage 5: Cache Manager (initialized after matcher is ready)
        self.cache_manager: Optional[CacheManager] = None
        
        # State tracking
        self._initialized = False
        self._started = False
        self._state_lock = asyncio.Lock()  # Protect state transitions
        self._active_tasks: set = set()  # Track active process() calls
        self._shutdown_event = asyncio.Event()  # Signal shutdown in progress
        
        # Circuit breaker state
        self._circuit_breaker_open = False
        self._circuit_breaker_consecutive_failures = 0
        self._circuit_breaker_consecutive_successes = 0
        self._circuit_breaker_last_failure_time: Optional[datetime] = None
        self._circuit_breaker_lock = asyncio.Lock()
        
        logger.info("MarketMappingPipeline created (not initialized)")
    
    async def initialize(self) -> None:
        """
        Initialize the pipeline.
        
        Steps:
        1. Build market index (Stage 1)
        2. Initialize matcher with index (Stage 3)
        3. Initialize cache manager (Stage 5)
        
        This should be called once at startup before processing events.
        
        If initialization fails, all partially initialized components are cleaned up
        to prevent inconsistent state.
        
        Raises:
            RuntimeError: If pipeline is already initialized
            Exception: If initialization fails (with cleanup performed)
        """
        if self._initialized:
            raise RuntimeError(
                "Pipeline already initialized. "
                "Call stop() and create a new instance to reinitialize."
            )
        
        logger.info("Initializing MarketMappingPipeline...")
        
        # Track what we've initialized for cleanup on failure
        initialized_components = []
        
        try:
            # Stage 1: Build market index
            logger.info("Stage 1: Building market index...")
            await self.market_index.build_index()
            initialized_components.append("market_index")
            logger.info(f"Market index built: {len(self.market_index.market_metadata)} markets")
            
            # Stage 3: Initialize matcher
            logger.info("Stage 3: Initializing matcher...")
            self.matcher = MarketMatcher(
                market_index=self.market_index,
                fuzzy_high_threshold=self.config.fuzzy_high_threshold,
                fuzzy_medium_threshold=self.config.fuzzy_medium_threshold,
                max_unmapped_events=self.config.max_unmapped_events,
            )
            initialized_components.append("matcher")
            logger.info("Matcher initialized")
            
            # Stage 5: Initialize cache manager
            logger.info("Stage 5: Initializing cache manager...")
            self.cache_manager = CacheManager(
                market_index=self.market_index,
                normalizer=self.normalizer,
                matcher=self.matcher,
                assigner=self.assigner,
                cache_ttl_hours=self.config.cache_ttl_hours,
                refresh_time=self.config.refresh_time,
                unmapped_log_path=self.config.unmapped_log_path
            )
            initialized_components.append("cache_manager")
            logger.info("Cache manager initialized")
            
            self._initialized = True
            logger.info("✅ MarketMappingPipeline initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize pipeline: {e}", exc_info=True)
            
            # Cleanup/rollback: Reset partially initialized components
            logger.warning(f"Rolling back initialization (initialized: {initialized_components})")
            
            if "cache_manager" in initialized_components:
                self.cache_manager = None
                logger.debug("Cleaned up cache_manager")
            
            if "matcher" in initialized_components:
                self.matcher = None
                logger.debug("Cleaned up matcher")
            
            if "market_index" in initialized_components:
                # Clear market index data
                self.market_index.composite_lookup.clear()
                self.market_index.title_list.clear()
                self.market_index.event_lookup.clear()
                self.market_index.market_metadata.clear()
                logger.debug("Cleaned up market_index")
            
            # Ensure _initialized remains False
            self._initialized = False
            
            logger.error("Pipeline initialization rolled back due to error")
            raise
    
    async def start(self) -> None:
        """
        Start background tasks.
        
        Starts:
        - Daily refresh loop (6 AM ET)
        - Eviction loop (hourly)
        
        Must call initialize() first.
        
        Thread-safe: Uses lock to prevent race conditions from concurrent calls.
        
        Raises:
            RuntimeError: If pipeline not initialized or already started
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")
        
        # Use lock to prevent race condition
        async with self._state_lock:
            if self._started:
                raise RuntimeError(
                    "Pipeline already started. "
                    "Call stop() before starting again."
                )
            
            logger.info("Starting background tasks...")
            await self.cache_manager.start()
            await self.cache_manager.warm_cache()
            self._started = True
            logger.info("✅ Background tasks started")
    
    async def stop(self) -> None:
        """
        Stop background tasks and wait for active processing to complete.
        
        Gracefully shuts down:
        1. Sets shutdown flag (prevents new process() calls)
        2. Waits for all active process() calls to complete
        3. Stops background tasks (daily refresh, eviction loops)
        
        Thread-safe: Uses lock to prevent race conditions from concurrent calls.
        
        Raises:
            RuntimeError: If pipeline not started
        
        Note:
            This method will block until all active processing tasks complete.
            If you need a hard shutdown, cancel the tasks manually before calling stop().
        """
        # Use lock to prevent race condition
        async with self._state_lock:
            if not self._started:
                raise RuntimeError(
                    "Pipeline not started. Nothing to stop."
                )
            
            logger.info("Stopping pipeline...")
            
            # Signal shutdown to prevent new process() calls
            self._shutdown_event.set()
            
            # Wait for active processing tasks to complete
            if self._active_tasks:
                logger.info(f"Waiting for {len(self._active_tasks)} active processing tasks to complete...")
                try:
                    # Wait for all active tasks with timeout
                    await asyncio.wait_for(
                        asyncio.gather(*self._active_tasks, return_exceptions=True),
                        timeout=30.0  # 30 second timeout for graceful shutdown
                    )
                    logger.info("All active processing tasks completed")
                except asyncio.TimeoutError:
                    logger.warning(
                        f"Timeout waiting for {len(self._active_tasks)} active tasks to complete. "
                        f"Proceeding with shutdown anyway."
                    )
                except Exception as e:
                    logger.error(f"Error waiting for active tasks: {e}", exc_info=True)
            
            # Stop background tasks
            logger.info("Stopping background tasks...")
            await self.cache_manager.stop()
            
            self._started = False
            self._shutdown_event.clear()  # Reset for potential restart
            logger.info("✅ Pipeline stopped")
    
    async def process(self, pinnacle_event: Dict) -> Optional[Dict]:
        """
        Process a Pinnacle event through the complete pipeline.
        
        Flow:
        1. Check circuit breaker (fail fast if open)
        2. Check cache (Stage 5)
           - HIT: Return cached assignment (<1 μs)
           - MISS: Continue to Stage 2
        3. Normalize event (Stage 2)
        4. Match to Kalshi market (Stage 3)
        5. Assign sides (Stage 4)
        6. Cache result (Stage 5)
        7. Update circuit breaker state
        
        Args:
            pinnacle_event: Raw Pinnacle/Pinnodds stream message
                {
                    "event_id": "12345",
                    "sport_id": 4,
                    "home": "Golden State Warriors",
                    "away": "Memphis Grizzlies",
                    "starts": "2026-05-12T02:00:00Z",
                    "period": 0,
                    "moneyline": {"home": -145, "away": 125}
                }
        
        Returns:
            SideAssignment dict if successful, None if failed:
                {
                    "home_ticker": "KXNBA-26MAY11GSWMEM-GSW",
                    "away_ticker": "KXNBA-26MAY11GSWMEM-MEM",
                    "home_fair_prob": 0.65,
                    "away_fair_prob": 0.35,
                    "home_team_code": "GSW",
                    "away_team_code": "MEM",
                    "event_ticker": "KXNBA-26MAY11GSWMEM"
                }
        
        Raises:
            RuntimeError: If pipeline not initialized, shutting down, or circuit breaker is open
            asyncio.TimeoutError: If processing exceeds timeout (default: 10 seconds)
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")
        
        # Check if shutdown is in progress
        if self._shutdown_event.is_set():
            raise RuntimeError("Pipeline is shutting down. Cannot process new events.")
        
        # Check circuit breaker
        if self.config.circuit_breaker_enabled:
            await self._check_circuit_breaker()
        
        # Create task for tracking
        current_task = asyncio.current_task()
        
        # Track this task
        self._active_tasks.add(current_task)
        
        try:
            # Stage 5: Get from cache or run pipeline with timeout protection
            result = await asyncio.wait_for(
                self.cache_manager.get_or_create(pinnacle_event),
                timeout=self.config.process_timeout_seconds
            )
            
            # Record success for circuit breaker
            if self.config.circuit_breaker_enabled:
                await self._record_success()
            
            return result
            
        except asyncio.TimeoutError:
            event_id = pinnacle_event.get('id', 'UNKNOWN')
            logger.error(
                f"Processing timeout for event {event_id} "
                f"(exceeded {self.config.process_timeout_seconds}s)"
            )
            
            # Record failure for circuit breaker
            if self.config.circuit_breaker_enabled:
                await self._record_failure()
            
            raise
            
        except Exception as e:
            # Record failure for circuit breaker
            if self.config.circuit_breaker_enabled:
                await self._record_failure()
            
            raise
            
        finally:
            # Always remove task from tracking, even if exception occurs
            self._active_tasks.discard(current_task)

    async def get_fresh_fair_prob_for_ticker(
        self,
        pinnacle_event: Dict,
        ticker: str,
    ) -> Optional[float]:
        """
        Rebuild fair probability for a ticker from the latest Pinnodds odds.

        Uses cached static mappings with fresh odds normalization, matching the
        cache-hit path in the hot odds callback.
        """
        if not self._initialized or self._shutdown_event.is_set():
            return None

        try:
            assignment = await asyncio.wait_for(
                self.cache_manager.get_or_create(pinnacle_event),
                timeout=self.config.process_timeout_seconds,
            )
        except Exception:
            logger.warning(
                "Failed to refresh fair probability for %s",
                ticker,
                exc_info=True,
            )
            return None

        if not assignment:
            return None

        for team_data in assignment.get("team_assignments", {}).values():
            if team_data.get("ticker") == ticker:
                fair_prob = team_data.get("fair_prob")
                if isinstance(fair_prob, (int, float)) and fair_prob > 0:
                    return float(fair_prob)
        return None
    
    async def process_batch(self, pinnacle_events: List[Dict]) -> List[Optional[Dict]]:
        """
        Process multiple Pinnacle events in batch.
        
        More efficient than calling process() in a loop because:
        - Concurrent processing
        - Shared cache lookups
        - Individual failure isolation (one failed event doesn't break the batch)
        
        Args:
            pinnacle_events: List of Pinnacle/Pinnodds stream messages
        
        Returns:
            List of SideAssignment dicts (None for failed events or exceptions)
            
        Raises:
            RuntimeError: If pipeline not initialized
            
        Note:
            Uses return_exceptions=True to handle individual failures gracefully.
            If an event processing raises an exception, it will be logged and
            returned as None in the results list, allowing other events to succeed.
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")
        
        # Process all events concurrently with exception isolation
        tasks = [self.process(event) for event in pinnacle_events]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Convert exceptions to None and log them
        processed_results = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                # Log the exception with context
                event_id = pinnacle_events[i].get('id', 'UNKNOWN')
                logger.error(
                    f"Failed to process event {event_id} in batch: {result}",
                    exc_info=result
                )
                processed_results.append(None)
            else:
                processed_results.append(result)
        
        return processed_results
    
    async def _check_circuit_breaker(self) -> None:
        """
        Check circuit breaker state and raise exception if open.
        
        Circuit breaker states:
        - CLOSED: Normal operation, requests pass through
        - OPEN: Too many failures, reject requests immediately (fail fast)
        - HALF_OPEN: Recovery timeout elapsed, allow test requests
        
        Raises:
            RuntimeError: If circuit breaker is open
        """
        async with self._circuit_breaker_lock:
            if not self._circuit_breaker_open:
                return  # Circuit closed, allow request
            
            # Circuit is open - check if recovery timeout has elapsed
            if self._circuit_breaker_last_failure_time:
                elapsed = (datetime.now(timezone.utc) - self._circuit_breaker_last_failure_time).total_seconds()
                
                if elapsed >= self.config.circuit_breaker_recovery_timeout:
                    # Enter HALF_OPEN state - allow test request
                    logger.info(
                        f"Circuit breaker entering HALF_OPEN state "
                        f"(recovery timeout {self.config.circuit_breaker_recovery_timeout}s elapsed)"
                    )
                    self._circuit_breaker_open = False
                    self._circuit_breaker_consecutive_successes = 0
                    return
            
            # Circuit still open - reject request
            raise RuntimeError(
                f"Circuit breaker is OPEN. Pipeline has failed "
                f"{self._circuit_breaker_consecutive_failures} consecutive times. "
                f"Will retry after {self.config.circuit_breaker_recovery_timeout}s."
            )
    
    async def _record_success(self) -> None:
        """
        Record a successful processing operation for circuit breaker.
        
        If in HALF_OPEN state and enough successes occur, close the circuit.
        """
        async with self._circuit_breaker_lock:
            self._circuit_breaker_consecutive_failures = 0
            self._circuit_breaker_consecutive_successes += 1
            
            # If we were in HALF_OPEN state and got enough successes, close circuit
            if self._circuit_breaker_consecutive_successes >= self.config.circuit_breaker_success_threshold:
                if self._circuit_breaker_open or self._circuit_breaker_last_failure_time:
                    logger.info(
                        f"Circuit breaker CLOSED after "
                        f"{self._circuit_breaker_consecutive_successes} consecutive successes"
                    )
                self._circuit_breaker_open = False
                self._circuit_breaker_last_failure_time = None
                self._circuit_breaker_consecutive_successes = 0
    
    async def _record_failure(self) -> None:
        """
        Record a failed processing operation for circuit breaker.
        
        If too many consecutive failures occur, open the circuit.
        """
        async with self._circuit_breaker_lock:
            self._circuit_breaker_consecutive_failures += 1
            self._circuit_breaker_consecutive_successes = 0
            self._circuit_breaker_last_failure_time = datetime.now(timezone.utc)
            
            # Check if we should open the circuit
            if (not self._circuit_breaker_open and 
                self._circuit_breaker_consecutive_failures >= self.config.circuit_breaker_failure_threshold):
                
                self._circuit_breaker_open = True
                logger.error(
                    f"Circuit breaker OPENED after "
                    f"{self._circuit_breaker_consecutive_failures} consecutive failures. "
                    f"Will retry after {self.config.circuit_breaker_recovery_timeout}s."
                )
    
    def get_circuit_breaker_state(self) -> Dict:
        """
        Get current circuit breaker state.
        
        Returns:
            Dictionary with circuit breaker status:
                {
                    "enabled": bool,
                    "state": "CLOSED" | "OPEN" | "HALF_OPEN",
                    "consecutive_failures": int,
                    "consecutive_successes": int,
                    "last_failure_time": str | None,
                    "seconds_until_retry": float | None
                }
        """
        if not self.config.circuit_breaker_enabled:
            return {"enabled": False, "state": "DISABLED"}
        
        state = "CLOSED"
        seconds_until_retry = None
        
        if self._circuit_breaker_open:
            state = "OPEN"
            if self._circuit_breaker_last_failure_time:
                elapsed = (datetime.now(timezone.utc) - self._circuit_breaker_last_failure_time).total_seconds()
                seconds_until_retry = max(0, self.config.circuit_breaker_recovery_timeout - elapsed)
        elif self._circuit_breaker_last_failure_time and self._circuit_breaker_consecutive_successes > 0:
            state = "HALF_OPEN"
        
        return {
            "enabled": True,
            "state": state,
            "consecutive_failures": self._circuit_breaker_consecutive_failures,
            "consecutive_successes": self._circuit_breaker_consecutive_successes,
            "last_failure_time": (
                self._circuit_breaker_last_failure_time.isoformat() 
                if self._circuit_breaker_last_failure_time else None
            ),
            "seconds_until_retry": seconds_until_retry
        }
    
    async def health_check(self) -> Dict:
        """
        Perform comprehensive health check of the pipeline.
        
        Checks:
        - Initialization status
        - Background tasks status
        - Market index freshness
        - Circuit breaker state
        - Cache health
        - Recent error rates
        
        Returns:
            Dictionary with health status:
                {
                    "healthy": bool,  # Overall health
                    "status": "healthy" | "degraded" | "unhealthy",
                    "components": {
                        "initialized": bool,
                        "background_tasks_running": bool,
                        "market_index_fresh": bool,
                        "circuit_breaker_closed": bool,
                        "cache_operational": bool
                    },
                    "details": {
                        "market_index_age_hours": float,
                        "market_count": int,
                        "cache_hit_rate": float,
                        "circuit_breaker_state": str,
                        "active_tasks": int
                    },
                    "issues": List[str]  # List of detected issues
                }
        
        Example:
            >>> health = await pipeline.health_check()
            >>> if not health["healthy"]:
            ...     logger.error(f"Pipeline unhealthy: {health['issues']}")
            >>> print(f"Status: {health['status']}")
        """
        issues = []
        components = {}
        details = {}
        
        # Check initialization
        components["initialized"] = self._initialized
        if not self._initialized:
            issues.append("Pipeline not initialized")
        
        # Check background tasks
        components["background_tasks_running"] = self._started
        if self._initialized and not self._started:
            issues.append("Background tasks not started (cache won't refresh)")
        
        # Check market index freshness (if initialized)
        if self._initialized:
            age_hours = self.get_market_index_age()
            
            if age_hours is not None:
                details["market_index_age_hours"] = round(age_hours, 2)
                
                # Consider stale if > 6 hours old
                components["market_index_fresh"] = not self.is_market_index_stale(max_age_hours=6.0)
                if self.is_market_index_stale(max_age_hours=6.0):
                    issues.append(f"Market index stale ({age_hours:.1f} hours old)")
            else:
                components["market_index_fresh"] = False
                issues.append("Market index never refreshed")
                details["market_index_age_hours"] = None
            
            # Market count
            details["market_count"] = len(self.market_index.market_metadata)
            if details["market_count"] == 0:
                issues.append("No markets in index")
        else:
            components["market_index_fresh"] = False
            details["market_index_age_hours"] = None
            details["market_count"] = 0
        
        # Check circuit breaker
        cb_state = self.get_circuit_breaker_state()
        details["circuit_breaker_state"] = cb_state.get("state", "UNKNOWN")
        components["circuit_breaker_closed"] = cb_state.get("state") == "CLOSED"
        
        if cb_state.get("state") == "OPEN":
            issues.append(
                f"Circuit breaker OPEN ({cb_state.get('consecutive_failures', 0)} failures)"
            )
        elif cb_state.get("state") == "HALF_OPEN":
            issues.append("Circuit breaker in HALF_OPEN state (testing recovery)")
        
        # Check cache health (if initialized)
        if self._initialized:
            cache_stats = self.cache_manager.get_stats()
            total_requests = cache_stats.get("cache_hits", 0) + cache_stats.get("cache_misses", 0)
            
            if total_requests > 0:
                hit_rate = cache_stats.get("cache_hits", 0) / total_requests
                details["cache_hit_rate"] = round(hit_rate, 4)
                
                # Consider unhealthy if hit rate < 50% (after warmup)
                components["cache_operational"] = hit_rate >= 0.5 or total_requests < 100
                if hit_rate < 0.5 and total_requests >= 100:
                    issues.append(f"Low cache hit rate ({hit_rate:.1%})")
            else:
                details["cache_hit_rate"] = None
                components["cache_operational"] = True  # No data yet
        else:
            components["cache_operational"] = False
            details["cache_hit_rate"] = None
        
        # Active tasks count
        details["active_tasks"] = len(self._active_tasks)
        if len(self._active_tasks) > 100:
            issues.append(f"High number of active tasks ({len(self._active_tasks)})")
        
        # Determine overall health
        critical_components = [
            components.get("initialized", False),
            components.get("circuit_breaker_closed", False)
        ]
        
        important_components = [
            components.get("market_index_fresh", False),
            components.get("cache_operational", False)
        ]
        
        # Overall status
        if all(critical_components) and all(important_components):
            status = "healthy"
            healthy = True
        elif all(critical_components):
            status = "degraded"
            healthy = False
        else:
            status = "unhealthy"
            healthy = False
        
        return {
            "healthy": healthy,
            "status": status,
            "components": components,
            "details": details,
            "issues": issues
        }
    
    async def get_stats(self) -> Dict:
        """
        Get comprehensive pipeline statistics.
        
        Thread-safe: Uses cache_manager's refresh lock to ensure consistent stats
        during market index refreshes.
        
        Returns:
            Dictionary with stats from all stages:
                {
                    # Stage 1: Market Index
                    "market_index": {
                        "total_markets": 1000,
                        "by_sport": {"KXNBA": 250, ...},
                        "last_refresh": "2026-05-11T06:00:00"
                    },
                    
                    # Stage 2: Normalizer
                    "normalizer": {
                        "total_processed": 1000,
                        "successful": 685,
                        "filtered_period": 250,
                        "unsupported_sport": 50,
                        "success_rate": "68.50%"
                    },
                    
                    # Stage 3: Matcher
                    "matcher": {
                        "total_attempts": 685,
                        "tier1_hits": 580,
                        "tier2_hits": 85,
                        "tier3_hits": 0,
                        "no_match": 20,
                        "match_rate": "97.08%"
                    },
                    
                    # Stage 4: Side Assigner
                    "assigner": {
                        "total_assignments": 665,
                        "successful": 650,
                        "failed_validation": 15,
                        "success_rate": "97.74%"
                    },
                    
                    # Stage 5: Cache Manager
                    "cache": {
                        "cache_hits": 850,
                        "cache_misses": 150,
                        "hit_rate": "85.00%",
                        "cache_size": 100,
                        "evictions": 50
                    },
                    
                    # Circuit Breaker
                    "circuit_breaker": {
                        "enabled": bool,
                        "state": "CLOSED" | "OPEN" | "HALF_OPEN",
                        "consecutive_failures": int,
                        "consecutive_successes": int
                    }
                }
        
        Raises:
            RuntimeError: If pipeline not initialized
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")
        
        # Use cache_manager's refresh lock to ensure consistent stats
        # This prevents reading stats while a refresh is in progress
        async with self.cache_manager._refresh_lock:
            normalizer_stats, matcher_stats = await asyncio.gather(
                self.normalizer.get_stats(),
                self.matcher.get_stats(),
            )
            stats = {
                "market_index": self.market_index.get_stats(),
                "normalizer": normalizer_stats,
                "matcher": matcher_stats,
                "assigner": self.assigner.get_stats(),
                "cache": self.cache_manager.get_stats(),
                "circuit_breaker": self.get_circuit_breaker_state(),
                "staleness": {
                    "is_stale": self.is_market_index_stale(),
                    "age_hours": self.get_market_index_age(),
                    "last_refresh": (
                        self.market_index.last_refresh.isoformat()
                        if self.market_index.last_refresh else None
                    )
                }
            }
        
        return stats
    
    def clear_cache(self) -> None:
        """
        Clear the entire cache.
        
        Useful for:
        - Testing
        - Forcing fresh lookups
        - After manual market index refresh
        
        Raises:
            RuntimeError: If pipeline not initialized
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")
        
        self.cache_manager.clear_cache()
        logger.info("Cache cleared")
    
    def invalidate_cache_entry(self, cache_key_or_event_id: str) -> bool:
        """
        Invalidate a specific cache entry.
        
        Useful when:
        - Market is settled
        - Odds change significantly
        - Manual correction needed
        
        Args:
            cache_key_or_event_id: Composite cache key
                (e.g. ``KXNBA:GSW:MEM:2026-05-11:1``) or Pinnacle event ID
        
        Returns:
            True if a cache entry was removed, False if nothing matched
        
        Raises:
            RuntimeError: If pipeline not initialized
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")
        
        removed = self.cache_manager.invalidate_entry(cache_key_or_event_id)
        if removed:
            logger.info(f"Cache entry invalidated: {cache_key_or_event_id}")
        else:
            logger.debug(f"No cache entry found for: {cache_key_or_event_id}")
        return removed
    
    def is_market_index_stale(self, max_age_hours: float = 6.0) -> bool:
        """
        Check if market index is stale.
        
        Args:
            max_age_hours: Maximum acceptable age in hours (default: 6.0)
        
        Returns:
            True if index is stale (older than max_age_hours or never refreshed)
            False if index is fresh
        
        Example:
            >>> if pipeline.is_market_index_stale():
            ...     logger.warning("Trading on stale market data!")
            ...     await pipeline.refresh_market_index()
        """
        if not self._initialized:
            return True  # Not initialized = stale
        
        if not self.market_index.last_refresh:
            return True  # Never refreshed = stale
        
        age_seconds = (datetime.now(timezone.utc) - self.market_index.last_refresh).total_seconds()
        age_hours = age_seconds / 3600
        
        return age_hours >= max_age_hours
    
    def get_market_index_age(self) -> Optional[float]:
        """
        Get age of market index in hours.
        
        Returns:
            Age in hours, or None if never refreshed
        
        Example:
            >>> age = pipeline.get_market_index_age()
            >>> if age and age > 3:
            ...     logger.warning(f"Market index is {age:.1f} hours old")
        """
        if not self._initialized or not self.market_index.last_refresh:
            return None
        
        age_seconds = (datetime.now(timezone.utc) - self.market_index.last_refresh).total_seconds()
        return age_seconds / 3600
    
    async def refresh_market_index(self, timeout: Optional[float] = 60.0) -> None:
        """
        Manually trigger market index refresh.
        
        This will:
        1. Rebuild market index from Kalshi API
        2. Clear cache (markets may have changed)
        3. Update matcher with new index
        
        Normally runs automatically at 6 AM ET, but can be triggered manually.
        
        LOCKING HIERARCHY:
        - This method acquires cache_manager._refresh_lock
        - Do NOT call this from within any code that holds _refresh_lock
        - Safe to call from process(), get_stats(), or external code
        
        Args:
            timeout: Maximum time to wait for refresh lock (default: 60 seconds)
                    Set to None to wait indefinitely
                    Raises TimeoutError if lock cannot be acquired
        
        Raises:
            RuntimeError: If pipeline not initialized
            asyncio.TimeoutError: If cannot acquire refresh lock within timeout
        
        Example:
            >>> # Safe - called from external code
            >>> await pipeline.refresh_market_index()
            
            >>> # Safe - with timeout
            >>> try:
            ...     await pipeline.refresh_market_index(timeout=30.0)
            ... except asyncio.TimeoutError:
            ...     logger.error("Refresh already in progress")
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")
        
        logger.info("Manual market index refresh triggered")
        
        # Try to acquire lock with timeout to prevent deadlock
        if timeout is not None:
            try:
                async with asyncio.timeout(timeout):
                    await self.cache_manager.refresh_market_index()
            except asyncio.TimeoutError:
                logger.error(
                    f"Failed to acquire refresh lock within {timeout}s. "
                    f"Another refresh may be in progress."
                )
                raise
        else:
            # No timeout - wait indefinitely (use with caution)
            await self.cache_manager.refresh_market_index()
        
        logger.info("✅ Market index refreshed")
    
    async def get_unmapped_events(self, limit: Optional[int] = None) -> List[Dict]:
        """
        Get list of events that failed to match.
        
        Useful for:
        - Identifying missing team aliases
        - Finding new teams/leagues
        - Debugging matching issues
        
        Args:
            limit: Maximum number of events to return (default: None = all events)
                   Use this to prevent large responses in production monitoring
        
        Returns:
            List of unmapped event details (most recent first):
                [
                    {
                        "event_id": "12345",
                        "sport": "KXNBA",
                        "home": "new team",
                        "away": "another team",
                        "date": "2026-05-11",
                        "timestamp": "2026-05-11T10:30:00Z"
                    }
                ]
        
        Raises:
            RuntimeError: If pipeline not initialized
            
        Note:
            The matcher internally limits storage to max_unmapped_events
            (default: 1000) to prevent memory leaks. Older events are
            automatically evicted when the limit is reached.
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")
        
        unmapped = await self.matcher.get_unmapped_events()
        
        # Apply limit if specified
        if limit is not None and limit > 0:
            return unmapped[:limit]
        
        return unmapped
    
    @property
    def is_initialized(self) -> bool:
        """Check if pipeline is initialized."""
        return self._initialized
    
    @property
    def is_started(self) -> bool:
        """Check if background tasks are running."""
        return self._started


# Convenience function for simple usage
async def create_pipeline(
    kalshi_client: "KalshiAsyncClient",
    config: Optional[PipelineConfig] = None,
    start_background_tasks: bool = False
) -> MarketMappingPipeline:
    """
    Create and initialize a complete matching pipeline.
    
    Convenience function that:
    1. Creates pipeline
    2. Initializes all stages
    3. Optionally starts background tasks
    
    Args:
        kalshi_client: Kalshi API client
        config: Pipeline configuration (uses defaults if None)
        start_background_tasks: Whether to start background tasks (default: False)
                               Set to True for production use to enable:
                               - Daily market index refresh (6 AM ET)
                               - Hourly cache eviction
    
    Returns:
        Initialized MarketMappingPipeline ready to use
    
    Example:
        # Testing/development (no background tasks)
        pipeline = await create_pipeline(kalshi_client)
        
        # Production (with background tasks)
        pipeline = await create_pipeline(kalshi_client, start_background_tasks=True)
        
        # Process events
        async def on_pinnacle_message(message):
            assignment = await pipeline.process(message)
            if assignment:
                await trade(assignment)
        
        # Shutdown
        await pipeline.stop()
    
    Note:
        Default is False to avoid surprising behavior in tests and development.
        Explicitly set to True in production to enable automatic maintenance.
    """
    pipeline = MarketMappingPipeline(kalshi_client, config)
    await pipeline.initialize()
    
    if start_background_tasks:
        await pipeline.start()
    
    return pipeline


# Export main classes
__all__ = [
    "MarketMappingPipeline",
    "PipelineConfig",
    "create_pipeline"
]
