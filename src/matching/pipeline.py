"""
Market Matching Pipeline

Maps Pinnacle/Pinnodds odds events to Kalshi markets:
- Stage 1: Market Index (open Kalshi sports markets, rebuilt every few minutes)
- Stage 2: Pinnacle Event Normalization (validation, vig removal)
- Stage 3: SportsMeld matching (event and side resolution, in the background)

Usage:
    pipeline = MarketMappingPipeline(kalshi_client, config)
    await pipeline.initialize()
    await pipeline.start()

    assignment = await pipeline.process(message)
    if assignment:
        await calculate_edge_and_trade(assignment)
    elif pipeline.is_match_pending(message):
        ...  # SportsMeld has not answered yet: keep the message and evaluate
             # it when pipeline.matcher.on_resolved reports the match

    await pipeline.stop()
"""

import asyncio
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple, TYPE_CHECKING

from src.matching.esports_matcher import TeamAliases
from src.matching.market_index import KalshiMarketIndex
from src.matching.normalizer import PinnacleNormalizer
from src.matching.sports import PINNODDS_SPORTS
from src.matching.sportsmeld_client import DEFAULT_BASE_URL, SportsMeldClient
from src.matching.sportsmeld_matcher import NOT_LISTED_REASONS, Resolution, SportsMeldMatcher
from src.matching.ticker_utils import extract_ticker_suffix
from src.utils.logger import get_logger

# Type checking imports (avoid circular imports)
if TYPE_CHECKING:
    from src.kalshi import KalshiAsyncClient

logger = get_logger(__name__)

# Key of the draw outcome in an assignment's team_assignments.
TIE_CODE = "TIE"


@dataclass
class PipelineConfig:
    """Configuration for the matching pipeline."""

    # Normalization settings
    devig_method: str = "power"
    devig_method_three_way: str = "power"
    # Second method for three-way books; None skips the robustness check.
    devig_check_method_three_way: Optional[str] = "multiplicative"
    min_overround: float = 0.98
    max_overround: float = 1.10

    # SportsMeld API
    sportsmeld_api_key: str = ""
    sportsmeld_base_url: str = DEFAULT_BASE_URL
    sportsmeld_requests_per_second: float = 3.0
    sportsmeld_max_events_per_source: int = 50
    sportsmeld_timeout_seconds: float = 10.0
    sportsmeld_batch_interval_seconds: float = 0.5

    # How long a resolved event-to-ticker mapping is trusted
    mapping_ttl_hours: float = 24.0

    # How often the rolling 24h contract volume of indexed markets is re-read
    volume_refresh_seconds: float = 300.0

    # How often the market index is rebuilt, so games Kalshi lists during the
    # day are matched and their order books followed
    index_refresh_seconds: float = 600.0

    # Operator JSON of esports team names that are the same team; None for none
    esports_team_aliases_file: Optional[str] = None

    # SPORTS_TO_MONITOR names whose Kalshi series are indexed; None for all
    sports: Optional[Tuple[str, ...]] = None

    # Index only games starting within this many hours; 0 for every open game
    market_horizon_hours: float = 0.0


class MarketMappingPipeline:
    """
    Matching pipeline orchestrator.

    Attributes:
        kalshi_client: Kalshi API client
        config: Pipeline configuration
        market_index: Stage 1 - Market index
        normalizer: Stage 2 - Event normalizer
        matcher: Stage 3 - SportsMeld matcher
        _initialized: Whether the market index has been built
        _started: Whether background tasks are running
    """

    def __init__(
        self,
        kalshi_client: "KalshiAsyncClient",
        config: Optional[PipelineConfig] = None,
        sportsmeld_client: Optional[SportsMeldClient] = None,
    ):
        """
        Initialize pipeline components.

        Args:
            kalshi_client: Kalshi API client for market data
            config: Pipeline configuration (uses defaults if None)
            sportsmeld_client: SportsMeld client (built from config if None)

        Raises:
            ValueError: If kalshi_client is None or invalid
        """
        if kalshi_client is None:
            raise ValueError("kalshi_client cannot be None")
        if not hasattr(kalshi_client, "get_markets"):
            raise ValueError(
                "kalshi_client missing required method 'get_markets'. "
                "Expected a valid KalshiAsyncClient instance."
            )

        self.kalshi_client: "KalshiAsyncClient" = kalshi_client
        self.config = config or PipelineConfig()

        # Stage 1: Market Index
        self.market_index = KalshiMarketIndex(
            kalshi_client,
            sports=self.config.sports,
            horizon_hours=self.config.market_horizon_hours,
        )

        # Stage 2: Normalizer. Events are labelled with their SportsMeld sport;
        # sports SportsMeld cannot match are filtered out here.
        self.normalizer = PinnacleNormalizer(
            devig_method=self.config.devig_method,
            devig_method_three_way=self.config.devig_method_three_way,
            devig_check_method_three_way=self.config.devig_check_method_three_way,
            sport_mappings=dict(PINNODDS_SPORTS),
            min_overround=self.config.min_overround,
            max_overround=self.config.max_overround,
        )

        # Stage 3: SportsMeld matcher
        self.sportsmeld_client = sportsmeld_client or SportsMeldClient(
            api_key=self.config.sportsmeld_api_key,
            base_url=self.config.sportsmeld_base_url,
            requests_per_second=self.config.sportsmeld_requests_per_second,
            timeout_seconds=self.config.sportsmeld_timeout_seconds,
        )
        self.matcher = SportsMeldMatcher(
            market_index=self.market_index,
            client=self.sportsmeld_client,
            max_events_per_source=self.config.sportsmeld_max_events_per_source,
            batch_interval_seconds=self.config.sportsmeld_batch_interval_seconds,
            mapping_ttl_seconds=self.config.mapping_ttl_hours * 3600,
            esports_aliases=TeamAliases(self.config.esports_team_aliases_file),
        )

        # State tracking
        self._initialized = False
        self._started = False
        self._refresh_task: Optional[asyncio.Task] = None
        self._volume_task: Optional[asyncio.Task] = None
        # Observer of every normalized alert, mapped to Kalshi or not.
        # Failures never affect mapping.
        self.on_normalized: Optional[Callable[[Dict, Dict], None]] = None
        # Awaited after each rebuild, e.g. to follow newly listed markets' books.
        self.on_index_rebuilt: Optional[Callable[[], Awaitable[None]]] = None

        logger.info("MarketMappingPipeline created (not initialized)")

    async def initialize(self) -> None:
        """
        Build the market index. Call once at startup before processing events.

        Raises:
            RuntimeError: If pipeline is already initialized
            Exception: If the index build fails
        """
        if self._initialized:
            raise RuntimeError(
                "Pipeline already initialized. "
                "Call stop() and create a new instance to reinitialize."
            )

        logger.info("Initializing MarketMappingPipeline...")
        await self.market_index.build_index()
        self._initialized = True
        logger.info(
            f"✅ MarketMappingPipeline initialized: "
            f"{len(self.market_index.market_metadata)} markets indexed"
        )

    async def start(self) -> None:
        """
        Start background tasks: SportsMeld resolution and the periodic index rebuild.

        Raises:
            RuntimeError: If pipeline not initialized or already started
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")
        if self._started:
            raise RuntimeError(
                "Pipeline already started. Call stop() before starting again."
            )

        await self.matcher.start()
        self._refresh_task = asyncio.create_task(self._index_refresh_loop())
        self._volume_task = asyncio.create_task(self._volume_refresh_loop())
        self._started = True
        logger.info("✅ Matching pipeline background tasks started")

    async def stop(self) -> None:
        """
        Stop background tasks and close the SportsMeld client.

        Raises:
            RuntimeError: If pipeline not started
        """
        if not self._started:
            raise RuntimeError("Pipeline not started. Nothing to stop.")

        logger.info("Stopping pipeline...")
        for task in (self._refresh_task, self._volume_task):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._refresh_task = self._volume_task = None

        await self.matcher.stop()
        await self.sportsmeld_client.close()
        self._started = False
        logger.info("✅ Pipeline stopped")

    async def process(self, pinnacle_event: Dict, *, notify: bool = True) -> Optional[Dict]:
        """
        Map a Pinnacle event to Kalshi tickers with fresh fair probabilities.

        No network call is made here. An event SportsMeld has not resolved yet
        returns None and is queued; ``is_match_pending`` tells it apart from an
        event that has no Kalshi market.

        Args:
            notify: Report the normalized event to ``on_normalized``. False for
                re-reads of an already processed event (fair-value refreshes),
                which are not new alerts.
            pinnacle_event: Raw Pinnacle/Pinnodds stream message
                {
                    "id": "12345",
                    "sport_id": 3,
                    "home": "Golden State Warriors",
                    "away": "Memphis Grizzlies",
                    "starts": "2026-05-12T02:00:00Z",
                    "period": 0,
                    "moneyline": {"home": -145, "away": 125}
                }

        Returns:
            Assignment dict if the event is mapped, else None:
                {
                    "team_assignments": {
                        "GSW": {"ticker": "KXNBAGAME-26MAY11MEMGSW-GSW",
                                "fair_prob": 0.571, "pinnacle_role": "home"},
                        "MEM": {"ticker": "KXNBAGAME-26MAY11MEMGSW-MEM",
                                "fair_prob": 0.429, "pinnacle_role": "away"}
                    },
                    "event_ticker": "KXNBAGAME-26MAY11MEMGSW",
                    "team_codes": ["GSW", "MEM"]
                }

        Raises:
            RuntimeError: If pipeline not initialized
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")

        normalized = await self.normalizer.normalize(pinnacle_event)
        if not normalized:
            return None
        if notify and self.on_normalized is not None:
            try:
                self.on_normalized(pinnacle_event, normalized)
            except Exception:
                logger.exception("on_normalized observer failed")

        _state, resolution = self.matcher.lookup(normalized)
        if resolution is None:
            return None
        return self._build_assignment(resolution, normalized)

    def is_match_pending(self, pinnacle_event: Dict) -> bool:
        """Return True while SportsMeld has not yet answered for this event."""
        event_id = pinnacle_event.get("id") or pinnacle_event.get("event_id")
        return event_id is not None and self.matcher.is_pending(event_id)

    def not_listed_on_kalshi(self, pinnacle_event: Dict) -> bool:
        """True when the event's only problem is that Kalshi does not list its game."""
        event_id = pinnacle_event.get("id") or pinnacle_event.get("event_id")
        return (event_id is not None
                and self.matcher.rejection_reason(event_id) in NOT_LISTED_REASONS)

    def duplicate_of(self, pinnacle_event: Dict) -> Optional[str]:
        """The Pinnacle event holding this game's Kalshi market, when this is a duplicate listing."""
        event_id = pinnacle_event.get("id") or pinnacle_event.get("event_id")
        return self.matcher.duplicate_of(event_id) if event_id is not None else None

    @staticmethod
    def _build_assignment(resolution: Resolution, normalized: Dict) -> Dict[str, Any]:
        """Attach the latest fair probabilities to a resolved ticker mapping."""
        team_assignments = {
            (extract_ticker_suffix(resolution.home_ticker) or resolution.home_ticker): {
                "ticker": resolution.home_ticker,
                "fair_prob": normalized["fair_home_prob"],
                "check_fair_prob": normalized.get("check_fair_home_prob"),
                "pinnacle_role": "home",
            },
            (extract_ticker_suffix(resolution.away_ticker) or resolution.away_ticker): {
                "ticker": resolution.away_ticker,
                "fair_prob": normalized["fair_away_prob"],
                "check_fair_prob": normalized.get("check_fair_away_prob"),
                "pinnacle_role": "away",
            },
        }
        if resolution.tie_ticker:
            team_assignments[TIE_CODE] = {
                "ticker": resolution.tie_ticker,
                "fair_prob": normalized["fair_draw_prob"],
                "check_fair_prob": normalized.get("check_fair_draw_prob"),
                "pinnacle_role": "draw",
            }

        return {
            "team_assignments": team_assignments,
            "event_ticker": resolution.event_ticker,
            "team_codes": list(team_assignments),
        }

    async def get_fresh_fair_prob_for_ticker(
        self,
        pinnacle_event: Dict,
        ticker: str,
        *,
        check_probabilities: Optional[list] = None,
    ) -> Optional[float]:
        """
        Rebuild fair probability for a ticker from the latest Pinnodds odds.

        Uses the stored ticker mapping with fresh odds normalization, matching
        the hot odds callback. Exit checks and entry validation call this
        repeatedly for one alert, so it is not reported to ``on_normalized``.
        If supplied, check_probabilities receives the alternate devig estimate
        from this same normalization, without a second mapping or odds read.
        """
        if not self._initialized:
            return None

        try:
            assignment = await self.process(pinnacle_event, notify=False)
        except Exception:
            logger.warning(
                "Failed to refresh fair probability for %s",
                ticker,
                exc_info=True,
            )
            return None

        if not assignment:
            return None

        for team_data in assignment["team_assignments"].values():
            if team_data["ticker"] == ticker:
                if check_probabilities is not None and team_data.get("check_fair_prob") is not None:
                    check_probabilities.append(team_data["check_fair_prob"])
                fair_prob = team_data["fair_prob"]
                if isinstance(fair_prob, (int, float)) and fair_prob > 0:
                    return float(fair_prob)
        return None

    async def refresh_market_index(self) -> None:
        """Rebuild the Kalshi market index and revalidate mappings against it.

        Newly listed games become matchable, and events rejected for lack of
        a game are asked about again once a game they could be appears.
        """
        await self.market_index.build_index()
        self.matcher.on_index_refreshed()
        if self.on_index_rebuilt is not None:
            try:
                await self.on_index_rebuilt()
            except Exception:
                logger.exception("on_index_rebuilt hook failed")

    async def _index_refresh_loop(self) -> None:
        """Background task to rebuild the market index every index_refresh_seconds."""
        while True:
            try:
                await asyncio.sleep(self.config.index_refresh_seconds)
                await self.refresh_market_index()
            except asyncio.CancelledError:
                logger.info("Market index refresh loop cancelled")
                break
            except Exception as e:
                # The previous index stays in use until the next rebuild.
                logger.error(f"Market index refresh failed: {e}", exc_info=True)

    async def _volume_refresh_loop(self) -> None:
        """Background task to keep the 24h contract volume of indexed markets current."""
        while True:
            try:
                await asyncio.sleep(self.config.volume_refresh_seconds)
                await self.market_index.refresh_volumes()
            except asyncio.CancelledError:
                logger.info("Volume refresh loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error refreshing market volumes: {e}", exc_info=True)

    async def get_stats(self) -> Dict:
        """
        Get pipeline statistics.

        Returns:
            {
                "market_index": {"total_markets": ..., "fixtures": ..., "metrics": {...}},
                "normalizer": {"total_processed": ..., "successful": ..., ...},
                "matcher": {"resolved": ..., "unmatched": ..., "pending": ..., ...},
                "sportsmeld": {"requests": ..., "rate_limited": ..., "failures": ...}
            }

        Raises:
            RuntimeError: If pipeline not initialized
        """
        if not self._initialized:
            raise RuntimeError("Pipeline not initialized. Call initialize() first.")

        return {
            "market_index": self.market_index.get_stats(),
            "normalizer": await self.normalizer.get_stats(),
            "matcher": self.matcher.get_stats(),
            "sportsmeld": dict(self.sportsmeld_client.stats),
        }
