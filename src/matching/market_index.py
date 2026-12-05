"""
Kalshi Market Index Builder - Stage 1 of Market Mapping Pipeline

Builds and maintains:
- Market metadata for every open market in the supported series
- Event ticker -> all markets for that game
- Head-to-head fixtures (one per game) for SportsMeld event matching
"""

import asyncio
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Dict, Iterable, List, Tuple, Optional, Any, TypedDict
from zoneinfo import ZoneInfo
from collections import defaultdict

from src.utils.fee_schedule import MarketFee
from src.utils.logger import get_logger
from src.utils.timestamps import parse_timestamp
from .sports import HEAD_TO_HEAD_SERIES, series_sports, sport_for_series
from .ticker_utils import (
    extract_ticker_suffix,
    parse_event_start_time_et,
    parse_game_date_from_event_ticker,
)

logger = get_logger(__name__)


# Type definitions for API responses
class MarketDict(TypedDict, total=False):
    """Type definition for market dictionary from Kalshi API."""
    ticker: str
    event_ticker: str
    title: str
    close_time: str
    yes_sub_title: str
    expected_expiration_time: str
    volume_24h_fp: str
    status: str
    yes_bid: Optional[int]
    yes_ask: Optional[int]
    no_bid: Optional[int]
    no_ask: Optional[int]


def validate_market_dict(market: Dict[str, Any]) -> bool:
    """
    Validate that a market dictionary has required fields.
    
    Args:
        market: Market dictionary to validate
        
    Returns:
        True if valid, False otherwise
    """
    required_fields = ['ticker', 'event_ticker', 'title', 'close_time']
    
    for field in required_fields:
        if field not in market:
            logger.warning(f"Market missing required field '{field}': {market.get('ticker', 'UNKNOWN')}")
            return False
        
        if not market[field]:
            logger.warning(f"Market has empty '{field}': {market.get('ticker', 'UNKNOWN')}")
            return False
    
    return True

# Eastern timezone for date conversions
ET = ZoneInfo("America/New_York")

# Close times older than this since last index/refresh are treated as untrusted
CLOSE_TIME_MAX_AGE_SECONDS = 4 * 3600


# Kalshi publishes when a game is expected to end, not when it starts. Games
# are listed to expire about this long after their scheduled start.
EXPECTED_GAME_DURATION = timedelta(hours=3)

# Outcome names and ticker suffixes Kalshi uses for the draw market of a
# 3-way event.
TIE_OUTCOME_NAMES = frozenset({"tie", "draw"})
TIE_TICKER_SUFFIXES = frozenset({"TIE", "DRAW"})


def parse_contract_count(value: Any) -> float:
    """
    Read a Kalshi fixed-point contract count ("436108.23", the ``*_fp`` fields).

    Anything missing, malformed, negative, or not finite counts as zero, which
    the liquidity filter rejects: unknown volume is never treated as liquid.
    """
    try:
        count = float(value)
    except (TypeError, ValueError):
        return 0.0
    return count if math.isfinite(count) and count >= 0 else 0.0


class StaleCloseTimeError(Exception):
    """Raised when market close time data cannot be trusted for trading."""


@dataclass(frozen=True)
class KalshiFixture:
    """One head-to-head Kalshi game: two participant markets and an optional tie."""

    event_ticker: str
    sport: str
    series_ticker: str
    game_date_et: str
    # Participant outcome name -> market ticker, exactly two entries.
    outcomes: Tuple[Tuple[str, str], ...]
    tie_ticker: Optional[str]
    start_time_utc: Optional[datetime]
    # True when the start time was read from the ticker rather than estimated.
    start_time_exact: bool

    @property
    def outcome_names(self) -> Tuple[str, str]:
        return self.outcomes[0][0], self.outcomes[1][0]

# Kalshi series the index fetches: the head-to-head game-winner series that
# can become fixtures. Other series (spreads, totals, props, futures) cannot be
# priced from a Pinnacle moneyline, so fetching or subscribing to them is waste.
SUPPORTED_SERIES = list(HEAD_TO_HEAD_SERIES)


class KalshiMarketIndex:
    """
    Maintains an in-memory index of all open Kalshi sports markets.
    
    This index is built at startup and refreshed periodically to enable
    fast O(1) lookups during live trading.
    """
    
    def __init__(
        self,
        kalshi_client,
        sports: Optional[Iterable[str]] = None,
        horizon_hours: float = 0.0,
    ):
        """
        Initialize the market index.
        
        Args:
            kalshi_client: Authenticated Kalshi API client
            sports: SPORTS_TO_MONITOR names whose series are indexed; None
                indexes every supported series
            horizon_hours: Index only games starting within this many hours;
                games already started stay while Kalshi lists them open.
                0 indexes every open game.
        """
        self.client = kalshi_client
        self.sports: Optional[frozenset] = None if sports is None else series_sports(sports)
        self.horizon = timedelta(hours=horizon_hours) if horizon_hours > 0 else None
        
        # Event ticker -> all markets for that game
        # Key: event_ticker (e.g., "KXNBAGAME-26MAY11GSWMEM")
        # Value: List of market tickers under that event
        self.event_lookup: Dict[str, List[str]] = defaultdict(list)

        # Metadata for each market (for staleness checks and debugging)
        # Key: market ticker
        # Value: {close_time_utc, event_ticker, title, series_ticker, ...}
        self.market_metadata: Dict[str, dict] = {}

        # Head-to-head fixtures offered to SportsMeld, grouped by
        # (SportsMeld sport, ET game date).
        self.fixtures: Dict[Tuple[str, str], List[KalshiFixture]] = {}
        
        # Track last refresh time
        self.last_refresh: Optional[datetime] = None
        self.refresh_in_progress: bool = False
        self.refresh_lock = asyncio.Lock()  # Prevent race conditions
        
        # Metrics tracking
        self.metrics = {
            "total_builds": 0,
            "successful_builds": 0,
            "failed_builds": 0,
            "last_build_duration_seconds": 0.0,
            "avg_build_duration_seconds": 0.0,
            "min_build_duration_seconds": float('inf'),
            "max_build_duration_seconds": 0.0,
            "total_build_time_seconds": 0.0,
            "markets_by_series": {},  # series_ticker -> count
            "series_with_zero_markets": [],
            "invalid_markets_filtered": 0,
            # Open markets left out because their game starts past the horizon
            "markets_beyond_horizon": 0,
            "last_build_timestamp": None,
            "pagination_stats": {
                "total_pages_fetched": 0,
                "series_with_pagination": [],
            }
        }
        
    async def build_index(self) -> None:
        """
        Build the complete market index from scratch.
        
        This pulls all open markets from Kalshi for supported sports series
        and constructs the three lookup structures.
        
        Should be called at startup (6 AM ET) and periodically (every 2 hours).
        
        Uses build-then-swap: staging structures are populated while the active
        index remains readable, then atomically swapped when complete.
        """
        async with self.refresh_lock:
            if self.refresh_in_progress:
                logger.warning("Index refresh already in progress, skipping")
                return
            self.refresh_in_progress = True

        start_time = datetime.now(timezone.utc)

        try:
            logger.info("Starting Kalshi market index build")

            staging = await self._build_staging_index()

            elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()
            total_markets = len(staging["market_metadata"])

            async with self.refresh_lock:
                self.metrics["total_builds"] += 1
                self.event_lookup = staging["event_lookup"]
                self.market_metadata = staging["market_metadata"]
                self.fixtures = staging["fixtures"]
                self.last_refresh = datetime.now(timezone.utc)

                self.metrics["last_build_duration_seconds"] = elapsed
                self.metrics["total_build_time_seconds"] += elapsed
                self.metrics["avg_build_duration_seconds"] = (
                    self.metrics["total_build_time_seconds"] / self.metrics["total_builds"]
                )
                self.metrics["min_build_duration_seconds"] = min(
                    self.metrics["min_build_duration_seconds"], elapsed
                )
                self.metrics["max_build_duration_seconds"] = max(
                    self.metrics["max_build_duration_seconds"], elapsed
                )
                self.metrics["last_build_timestamp"] = self.last_refresh.isoformat()
                self.metrics["successful_builds"] += 1

            logger.info(
                f"Market index build complete: {total_markets} markets indexed "
                f"in {elapsed:.2f}s"
            )
            logger.info(
                f"Lookup stats - Events: {len(self.event_lookup)}, "
                f"Head-to-head fixtures: {self._fixture_count()}"
            )
            self._log_build_metrics()

        except Exception as e:
            logger.error(f"Market index build failed: {e}", exc_info=True)
            async with self.refresh_lock:
                self.metrics["failed_builds"] += 1
            raise

        finally:
            async with self.refresh_lock:
                self.refresh_in_progress = False

    async def _attach_market_fees(
        self, series_ticker: str, market_metadata: Dict[str, dict],
    ) -> None:
        """Record each market's fee structure: its series', or its event's override.

        When the fees cannot be read the markets keep no fee entry, and fee
        estimates for them fall back to the configured global coefficients.
        """
        get_series_fee = getattr(self.client, "get_series_fee", None)
        get_overrides = getattr(self.client, "get_event_fee_overrides", None)
        if get_series_fee is None or get_overrides is None:
            return
        try:
            series_fee = await get_series_fee(series_ticker)
            overrides = await get_overrides(series_ticker)
        except Exception as e:
            logger.warning(
                f"Could not read fee structure for {series_ticker}; "
                f"using configured fee coefficients: {e}"
            )
            return

        for metadata in market_metadata.values():
            if metadata.get("series_ticker") != series_ticker:
                continue
            fee = MarketFee.resolve(series_fee, overrides.get(metadata["event_ticker"]))
            metadata["fee"] = fee
            if fee is not None and not fee.priceable:
                logger.warning(
                    f"{metadata['event_ticker']} uses unsupported fee type "
                    f"{fee.fee_type!r}; its markets will not be entered"
                )

    def get_market_fee(self, ticker: str) -> Optional[MarketFee]:
        """Fee structure of an indexed market, or None when it is unknown."""
        metadata = self.market_metadata.get(ticker)
        return metadata.get("fee") if metadata else None

    async def _build_staging_index(self) -> Dict[str, Any]:
        """
        Populate fresh lookup structures without disturbing the active index.

        Returns:
            Dict with event_lookup, market_metadata, fixtures
        """
        event_lookup: Dict[str, List[str]] = defaultdict(list)
        market_metadata: Dict[str, dict] = {}

        self.metrics["markets_by_series"] = {}
        self.metrics["series_with_zero_markets"] = []
        self.metrics["invalid_markets_filtered"] = 0
        self.metrics["markets_beyond_horizon"] = 0
        self.metrics["pagination_stats"]["total_pages_fetched"] = 0
        self.metrics["pagination_stats"]["series_with_pagination"] = []

        for series_ticker in self.indexed_series():
            try:
                seen_tickers: set[str] = set()
                markets = await self._fetch_all_markets_for_series(
                    series_ticker, seen_tickers
                )
                processed = self._process_markets(
                    markets,
                    series_ticker,
                    event_lookup,
                    market_metadata,
                )
                self.metrics["markets_by_series"][series_ticker] = processed
                if processed:
                    await self._attach_market_fees(series_ticker, market_metadata)

                if processed == 0:
                    self.metrics["series_with_zero_markets"].append(series_ticker)
                    logger.debug(f"No markets found for {series_ticker}")
                else:
                    logger.info(f"Indexed {processed} markets from {series_ticker}")

            except Exception as e:
                # Keep the series' markets from the previous build: one failed
                # request must not delist every game of a series until the
                # next rebuild.
                carried = self._carry_over_series(series_ticker, event_lookup, market_metadata)
                logger.error(
                    f"Failed to fetch markets for {series_ticker}: {e}; "
                    f"keeping {carried} markets from the previous build"
                )
                self.metrics["markets_by_series"][series_ticker] = carried
                if not carried:
                    self.metrics["series_with_zero_markets"].append(series_ticker)
                continue

        return {
            "event_lookup": dict(event_lookup),
            "market_metadata": market_metadata,
            "fixtures": self._build_fixtures(event_lookup, market_metadata),
        }
    
    def indexed_series(self) -> List[str]:
        """Supported series of the monitored sports, in fetch order."""
        if self.sports is None:
            return list(SUPPORTED_SERIES)
        return [series for series in SUPPORTED_SERIES if sport_for_series(series) in self.sports]

    def _beyond_horizon(self, start_time_utc: Optional[datetime], now: datetime) -> bool:
        """True when a game is scheduled to start after the horizon.

        A game whose start cannot be read is kept: leaving it out could hide
        a game that is on today.
        """
        return (
            self.horizon is not None
            and start_time_utc is not None
            and start_time_utc > now + self.horizon
        )

    def _carry_over_series(
        self,
        series_ticker: str,
        event_lookup: Dict[str, List[str]],
        market_metadata: Dict[str, dict],
    ) -> int:
        """Copy a series' markets from the active index into a staging build.

        Returns:
            Number of markets copied
        """
        carried = {
            ticker: metadata for ticker, metadata in self.market_metadata.items()
            if metadata.get("series_ticker") == series_ticker
        }
        market_metadata.update(carried)
        for event_ticker, tickers in self.event_lookup.items():
            if tickers and tickers[0] in carried:
                event_lookup[event_ticker] = list(tickers)
        return len(carried)

    async def _fetch_all_markets_for_series(
        self,
        series_ticker: str,
        seen_tickers: set[str],
        refresh: bool = False,
    ) -> List[MarketDict]:
        """
        Fetch all open markets for a given series, handling pagination.
        
        Args:
            series_ticker: Series to fetch (e.g., "KXNBA")
            seen_tickers: Tickers already seen, used to drop duplicates across pages
            refresh: True for a periodic volume refresh, which leaves the build
                metrics alone and logs at debug level

        Returns:
            List of validated market dictionaries from Kalshi API
            
        Raises:
            ValueError: If API response format is invalid
            Exception: If API call fails (propagated from client)
            
        Note:
            Exceptions are intentionally not caught here - caller handles them
            to allow series-specific error handling without stopping the entire build.
        """
        all_markets: List[MarketDict] = []
        cursor = None
        page = 0
        
        while True:
            page += 1
            if not refresh:
                self.metrics["pagination_stats"]["total_pages_fetched"] += 1
            
            # Call Kalshi GET /markets with status=open and series_ticker
            # IMPORTANT: Pass cursor for pagination (if we have one)
            response = await self.client.get_markets(
                series_ticker=series_ticker,
                status="open",
                limit=1000,  # Max per page
                cursor=cursor,  # Pass cursor from previous response
                use_cache=False  # Don't use cache for index building
            )
            
            # Validate response format
            if not isinstance(response, dict):
                raise ValueError(
                    f"Invalid response type from get_markets: expected dict, got {type(response)}"
                )
            
            if "markets" not in response:
                raise ValueError(
                    f"Response missing 'markets' key: {list(response.keys())}"
                )
            
            # Extract markets from response
            markets = response.get("markets", [])
            
            if not isinstance(markets, list):
                raise ValueError(
                    f"Invalid markets type: expected list, got {type(markets)}"
                )
            
            if not markets:
                # No markets in this response, we're done
                break
            
            # Validate each market has required fields
            valid_markets = [m for m in markets if validate_market_dict(m)]
            
            invalid_count = len(markets) - len(valid_markets)
            if invalid_count > 0:
                self.metrics["invalid_markets_filtered"] += invalid_count
                logger.warning(
                    f"Filtered out {invalid_count} invalid markets "
                    f"from {series_ticker} page {page}"
                )

            for market in valid_markets:
                ticker = market["ticker"]
                if ticker in seen_tickers:
                    logger.warning(
                        f"Duplicate market ticker detected across pagination for "
                        f"{series_ticker}: {ticker}, skipping"
                    )
                    continue
                seen_tickers.add(ticker)
                all_markets.append(market)

            logger.debug(
                f"Fetched page {page}: {len(valid_markets)}/{len(markets)} valid markets "
                f"for {series_ticker}"
            )
            
            # Check if there are more pages
            # Kalshi API returns cursor for pagination
            new_cursor = response.get("cursor")
            
            # Stop if no cursor or cursor hasn't changed (prevents infinite loop)
            if not new_cursor or new_cursor == cursor:
                break
            
            # Safety check: Stop if we got fewer markets than requested
            # This shouldn't happen if cursor logic is correct, but acts as a failsafe
            if len(markets) < 1000:
                logger.warning(
                    f"Got {len(markets)} markets but cursor still present for {series_ticker}. "
                    f"This may indicate an API inconsistency. Stopping pagination."
                )
                break
            
            # Update cursor for next iteration
            cursor = new_cursor
        
        # Track series that required pagination
        if page > 1 and not refresh:
            self.metrics["pagination_stats"]["series_with_pagination"].append({
                "series": series_ticker,
                "pages": page,
                "total_markets": len(all_markets)
            })
        
        if all_markets:
            (logger.debug if refresh else logger.info)(
                f"Fetched total of {len(all_markets)} valid markets for {series_ticker} "
                f"across {page} page(s)"
            )
        
        return all_markets
    
    def _process_markets(
        self,
        markets: List[MarketDict],
        series_ticker: str,
        event_lookup: Dict[str, List[str]],
        market_metadata: Dict[str, dict],
    ) -> int:
        """
        Process a batch of markets and add them to the lookup structures.

        Args:
            markets: List of validated market dicts from Kalshi API
            series_ticker: The series these markets belong to
            event_lookup: Target event ticker index
            market_metadata: Target market metadata store
            
        Returns:
            Number of markets successfully processed
        """
        processed_count = 0
        now = datetime.now(timezone.utc)

        for market in markets:
            try:
                ticker = market["ticker"]
                
                event_ticker = market["event_ticker"]
                title = market["title"]
                close_time_raw = market["close_time"]

                try:
                    close_time_utc = parse_timestamp(close_time_raw)
                except ValueError as e:
                    logger.warning(
                        f"Invalid close_time format for {ticker}: {close_time_raw} - {e}"
                    )
                    continue
                
                start_time_utc, start_time_exact = self._estimate_start_time(
                    event_ticker, market.get("expected_expiration_time")
                )
                if self._beyond_horizon(start_time_utc, now):
                    # Listed early; a later rebuild indexes it once it is near.
                    self.metrics["markets_beyond_horizon"] += 1
                    continue

                # Prefer the scheduled game date encoded in the event ticker (YYMMMDD).
                # close_time is days after the game, so it is only a last resort.
                ticker_date_et = parse_game_date_from_event_ticker(event_ticker)
                if ticker_date_et:
                    game_date_et = ticker_date_et
                elif start_time_utc is not None:
                    game_date_et = start_time_utc.astimezone(ET).strftime("%Y-%m-%d")
                else:
                    game_date_et = close_time_utc.astimezone(ET).strftime("%Y-%m-%d")

                # Store metadata
                market_metadata[ticker] = {
                    "close_time_utc": close_time_utc,
                    "close_time_refreshed_at": datetime.now(timezone.utc),
                    "event_ticker": event_ticker,
                    "title": title,
                    "series_ticker": series_ticker,
                    "game_date_et": game_date_et,
                    "outcome_name": str(market.get("yes_sub_title") or "").strip(),
                    'settlement_rules': {key: str(market.get(key) or '') for key in
                                         ('rules_primary', 'rules_secondary', 'title', 'yes_sub_title')},
                    # Contracts traded in the last 24 hours (Kalshi's volume_24h_fp)
                    "volume_24h": parse_contract_count(market.get("volume_24h_fp")),
                    "start_time_utc": start_time_utc,
                    "start_time_exact": start_time_exact,
                }

                # Add to event lookup (event_ticker -> markets)
                event_lookup[event_ticker].append(ticker)

                processed_count += 1
                
            except KeyError as e:
                logger.warning(
                    f"Market missing required field {e}: {market.get('ticker', 'UNKNOWN')}"
                )
                continue
            except Exception as e:
                logger.warning(
                    f"Failed to process market {market.get('ticker', 'UNKNOWN')}: {e}"
                )
                continue
        
        return processed_count
    
    @staticmethod
    def _estimate_start_time(
        event_ticker: str,
        expected_expiration_time: Optional[str],
    ) -> Tuple[Optional[datetime], bool]:
        """
        Return (scheduled start in UTC, whether it is exact).

        The start is exact when the event ticker encodes HHMM. Otherwise it is
        estimated from the expected expiration, which Kalshi sets to roughly
        the end of the game.
        """
        ticker_start = parse_event_start_time_et(event_ticker)
        if ticker_start is not None:
            return ticker_start.astimezone(timezone.utc), True

        if expected_expiration_time:
            try:
                expected_end = parse_timestamp(expected_expiration_time)
            except ValueError:
                return None, False
            return expected_end - EXPECTED_GAME_DURATION, False

        return None, False

    @staticmethod
    def _build_fixtures(
        event_lookup: Dict[str, List[str]],
        market_metadata: Dict[str, dict],
    ) -> Dict[Tuple[str, str], List[KalshiFixture]]:
        """
        Reduce game-winner events to head-to-head fixtures.

        An event qualifies only when it holds exactly two participant markets
        with distinct names, plus at most one tie market. Anything else (props,
        multi-line events, malformed data) is left out rather than guessed at.
        """
        fixtures: Dict[Tuple[str, str], List[KalshiFixture]] = defaultdict(list)

        for event_ticker, tickers in event_lookup.items():
            first = market_metadata.get(tickers[0]) if tickers else None
            if not first:
                continue
            sport = sport_for_series(first["series_ticker"])
            if not sport:
                continue

            participants: List[Tuple[str, str]] = []
            tie_tickers: List[str] = []
            for ticker in tickers:
                name = market_metadata[ticker].get("outcome_name") or ""
                if (
                    name.casefold() in TIE_OUTCOME_NAMES
                    or extract_ticker_suffix(ticker) in TIE_TICKER_SUFFIXES
                ):
                    tie_tickers.append(ticker)
                else:
                    participants.append((name, ticker))

            names = [name for name, _ticker in participants]
            if (
                len(participants) != 2
                or len(tie_tickers) > 1
                or not all(names)
                or names[0].casefold() == names[1].casefold()
            ):
                continue

            fixtures[(sport, first["game_date_et"])].append(
                KalshiFixture(
                    event_ticker=event_ticker,
                    sport=sport,
                    series_ticker=first["series_ticker"],
                    game_date_et=first["game_date_et"],
                    outcomes=tuple(participants),
                    tie_ticker=tie_tickers[0] if tie_tickers else None,
                    start_time_utc=first.get("start_time_utc"),
                    start_time_exact=bool(first.get("start_time_exact")),
                )
            )

        return dict(fixtures)

    def _fixture_count(self) -> int:
        return sum(len(fixtures) for fixtures in self.fixtures.values())

    def _log_build_metrics(self) -> None:
        """
        Log detailed metrics about the index build.
        
        This provides visibility into build performance and data quality.
        """
        logger.info("=" * 60)
        logger.info("INDEX BUILD METRICS")
        logger.info("=" * 60)
        
        # Build performance
        logger.info(f"Build Duration: {self.metrics['last_build_duration_seconds']:.2f}s")
        logger.info(f"Average Build Time: {self.metrics['avg_build_duration_seconds']:.2f}s")
        logger.info(f"Min Build Time: {self.metrics['min_build_duration_seconds']:.2f}s")
        logger.info(f"Max Build Time: {self.metrics['max_build_duration_seconds']:.2f}s")
        logger.info(f"Total Builds: {self.metrics['total_builds']} "
                   f"(Success: {self.metrics['successful_builds']}, "
                   f"Failed: {self.metrics['failed_builds']})")
        
        # Market counts
        total_markets = len(self.market_metadata)
        logger.info(f"\nTotal Markets Indexed: {total_markets}")
        logger.info(f"Invalid Markets Filtered: {self.metrics['invalid_markets_filtered']}")
        if self.horizon is not None:
            logger.info(
                f"Markets Starting After {self.horizon.total_seconds() / 3600:g}h "
                f"(not indexed yet): {self.metrics['markets_beyond_horizon']}"
            )
        
        # Top series by market count
        sorted_series = sorted(
            self.metrics["markets_by_series"].items(),
            key=lambda x: x[1],
            reverse=True
        )
        logger.info(f"\nTop 10 Series by Market Count:")
        for series, count in sorted_series[:10]:
            percentage = (count / total_markets * 100) if total_markets > 0 else 0
            logger.info(f"  {series}: {count} markets ({percentage:.1f}%)")
        
        # Series with zero markets
        zero_count = len(self.metrics["series_with_zero_markets"])
        if zero_count > 0:
            logger.warning(f"\nSeries with Zero Markets ({zero_count}):")
            for series in self.metrics["series_with_zero_markets"][:20]:  # Show first 20
                logger.warning(f"  - {series}")
            if zero_count > 20:
                logger.warning(f"  ... and {zero_count - 20} more")
            logger.warning(f"Consider removing these {zero_count} series to improve build time")
        
        # Pagination stats
        pagination_count = len(self.metrics["pagination_stats"]["series_with_pagination"])
        logger.info(f"\nPagination Stats:")
        logger.info(f"  Total Pages Fetched: {self.metrics['pagination_stats']['total_pages_fetched']}")
        logger.info(f"  Series Requiring Pagination: {pagination_count}")
        
        if pagination_count > 0:
            logger.info(f"  Series with Multiple Pages:")
            for item in self.metrics["pagination_stats"]["series_with_pagination"]:
                logger.info(f"    {item['series']}: {item['pages']} pages, "
                          f"{item['total_markets']} markets")
        
        # Lookup structure sizes
        logger.info(f"\nLookup Structure Sizes:")
        logger.info(f"  Event Groups: {len(self.event_lookup)}")
        logger.info(f"  Head-to-head Fixtures: {self._fixture_count()}")
        
        logger.info("=" * 60)

    
    async def refresh_volumes(self) -> int:
        """
        Update the 24h contract volume of every indexed market in place.

        Volume is a rolling figure, so the value captured when the index was
        built goes stale within hours: a market listed days ahead is quiet at
        build time and busy at game time. This re-reads the supported series
        without rebuilding the index. A series that fails to load keeps its
        previous volumes.

        Returns:
            Number of markets whose volume was updated
        """
        if self.refresh_in_progress:
            logger.info("Skipping volume refresh while index rebuild is in progress")
            return 0

        updated = 0
        for series_ticker in self.indexed_series():
            try:
                markets = await self._fetch_all_markets_for_series(
                    series_ticker, set(), refresh=True
                )
            except Exception as e:
                logger.warning(f"Volume refresh failed for {series_ticker}: {e}")
                continue

            for market in markets:
                metadata = self.market_metadata.get(market["ticker"])
                if metadata is not None:
                    metadata["volume_24h"] = parse_contract_count(market.get("volume_24h_fp"))
                    updated += 1

        logger.debug(f"Refreshed 24h volume for {updated} markets")
        return updated

    def get_fixtures(self, sport: str, game_date_et: str) -> List[KalshiFixture]:
        """
        Get the head-to-head fixtures for one sport on one ET game date.

        Args:
            sport: SportsMeld sport name (e.g., "basketball")
            game_date_et: Game date in ET (YYYY-MM-DD format)

        Returns:
            Snapshot list of fixtures, empty if there are none
        """
        return list(self.fixtures.get((sport, game_date_et), ()))

    def get_market_metadata(self, ticker: str) -> Optional[Dict[str, Any]]:
        """
        Get metadata for a specific market ticker.
        
        Args:
            ticker: Market ticker
            
        Returns:
            Metadata dict with keys: close_time_utc, event_ticker, title,
            series_ticker, game_date_et, outcome_name, start_time_utc.
            Returns None if not found.
        """
        market_metadata = self.market_metadata
        meta = market_metadata.get(ticker)
        return dict(meta) if meta is not None else None
    
    def _close_time_is_trusted(self, ticker: str) -> bool:
        """Return True when close_time_utc for ticker is fresh enough to trade on."""
        now = datetime.now(timezone.utc)

        if self.last_refresh:
            age = (now - self.last_refresh).total_seconds()
            if age <= CLOSE_TIME_MAX_AGE_SECONDS:
                return True

        metadata = self.market_metadata.get(ticker)
        if not metadata:
            return False

        # Close-time refresh is skipped while the index rebuilds. Use the active
        # snapshot instead of failing closed for the entire rebuild window.
        if self.refresh_in_progress and metadata.get("close_time_utc"):
            return True

        refreshed_at = metadata.get("close_time_refreshed_at")
        if refreshed_at and (now - refreshed_at).total_seconds() <= CLOSE_TIME_MAX_AGE_SECONDS:
            return True

        return False

    def _seconds_until_close(self, ticker: str) -> float:
        metadata = self.market_metadata.get(ticker)
        if not metadata:
            raise ValueError(
                f"Market {ticker} not found in index. "
                f"This could indicate: (1) market is closed, (2) pagination bug, "
                f"(3) series not in SUPPORTED_SERIES, or (4) index needs refresh."
            )

        close_time = metadata["close_time_utc"]
        now = datetime.now(timezone.utc)
        return (close_time - now).total_seconds()

    async def ensure_trusted_close_time(self, ticker: str) -> None:
        """
        Refresh close time when stale, or raise if it cannot be made trustworthy.
        """
        if self._close_time_is_trusted(ticker):
            return

        logger.info(f"Refreshing stale close time for {ticker}")
        refreshed = await self.refresh_close_times([ticker])
        if refreshed == 0 or not self._close_time_is_trusted(ticker):
            raise StaleCloseTimeError(
                f"Close time for {ticker} is stale and could not be refreshed"
            )

    def is_market_closing_soon(self, ticker: str, buffer_seconds: int = 60) -> bool:
        """
        Check if a market is closing within the buffer window.
        
        This is the staleness guard from Stage 5.
        
        Args:
            ticker: Market ticker to check
            buffer_seconds: How many seconds before close to consider "closing soon"
            
        Returns:
            True if market closes within buffer_seconds, False otherwise
            
        Raises:
            ValueError: If ticker is not found in index (forces investigation)
            StaleCloseTimeError: If close time data is too old to trust
        """
        if not self._close_time_is_trusted(ticker):
            if self.last_refresh:
                age_hours = (
                    datetime.now(timezone.utc) - self.last_refresh
                ).total_seconds() / 3600
                message = (
                    f"Close time for {ticker} is stale "
                    f"(index age={age_hours:.1f}h)"
                )
            else:
                message = (
                    f"Close time for {ticker} is stale (index never refreshed)"
                )
            raise StaleCloseTimeError(message)

        return self._seconds_until_close(ticker) <= buffer_seconds

    async def check_market_closing_soon(
        self,
        ticker: str,
        buffer_seconds: int = 60,
    ) -> bool:
        """
        Ensure close time is trustworthy, then check the closing-soon buffer.
        """
        await self.ensure_trusted_close_time(ticker)
        return self._seconds_until_close(ticker) <= buffer_seconds
    
    async def refresh_close_times(self, tickers: Optional[List[str]] = None) -> int:
        """
        Refresh close times for specific markets without rebuilding entire index.
        
        This is a lightweight operation that only updates close_time_utc in metadata.
        Use this when you need fresh close times but don't want to rebuild the index.
        
        **IMPORTANT**: This is much faster than build_index() but only updates close times.
        Other market data (titles, status, prices) will NOT be updated.
        
        Args:
            tickers: List of market tickers to refresh. If None, refreshes all markets
                    in the index (still faster than full rebuild).
            
        Returns:
            Number of markets successfully refreshed
            
        Raises:
            Exception: If API calls fail
            
        Example:
            >>> # Refresh close times for specific markets
            >>> await index.refresh_close_times(["KXNBA-26MAY11GSWLAL-GSW"])
            
            >>> # Refresh all close times (faster than full rebuild)
            >>> await index.refresh_close_times()
        """
        async with self.refresh_lock:
            if self.refresh_in_progress:
                logger.info(
                    "Skipping close time refresh while index rebuild is in progress"
                )
                return 0
            return await self._refresh_close_times_unlocked(tickers)

    async def _refresh_close_times_unlocked(self, tickers: Optional[List[str]] = None) -> int:
        """Refresh close times; caller must hold refresh_lock."""
        start_time = datetime.now(timezone.utc)
        
        # Determine which tickers to refresh
        if tickers is None:
            tickers_to_refresh = list(self.market_metadata.keys())
            logger.info(f"Refreshing close times for all {len(tickers_to_refresh)} markets")
        else:
            tickers_to_refresh = tickers
            logger.info(f"Refreshing close times for {len(tickers_to_refresh)} specific markets")
        
        if not tickers_to_refresh:
            logger.warning("No tickers to refresh")
            return 0
        
        refreshed_count = 0
        failed_count = 0
        
        # Batch API calls for efficiency (Kalshi allows batch requests)
        # Process in chunks of 100 to avoid overwhelming the API
        chunk_size = 100
        
        for i in range(0, len(tickers_to_refresh), chunk_size):
            chunk = tickers_to_refresh[i:i + chunk_size]
            
            try:
                # Fetch market data for this chunk
                # Note: We're using get_market() for each ticker
                # TODO: If Kalshi adds a batch endpoint, use that instead
                for ticker in chunk:
                    try:
                        # Fetch fresh market data
                        market_data = await self.client.get_market(ticker)
                        
                        if not market_data or "close_time" not in market_data:
                            logger.warning(f"No close_time in response for {ticker}")
                            failed_count += 1
                            continue
                        
                        # Parse new close time
                        try:
                            close_time_utc = parse_timestamp(market_data["close_time"])
                        except ValueError:
                            logger.warning(
                                f"Invalid close_time format for {ticker}: {market_data['close_time']}"
                            )
                            failed_count += 1
                            continue
                        
                        # Update metadata
                        if ticker in self.market_metadata:
                            self.market_metadata[ticker]["close_time_utc"] = close_time_utc
                            self.market_metadata[ticker]["close_time_refreshed_at"] = (
                                datetime.now(timezone.utc)
                            )
                            refreshed_count += 1
                        else:
                            logger.warning(f"Ticker {ticker} not in metadata (may have been removed)")
                            failed_count += 1
                        
                    except Exception as e:
                        logger.error(f"Failed to refresh close time for {ticker}: {e}")
                        failed_count += 1
                        continue
                
                # Small delay between chunks to avoid rate limiting
                if i + chunk_size < len(tickers_to_refresh):
                    await asyncio.sleep(0.1)
                
            except Exception as e:
                logger.error(f"Failed to process chunk {i//chunk_size + 1}: {e}")
                failed_count += len(chunk)
                continue
        
        elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()
        
        logger.info(
            f"Close time refresh complete: {refreshed_count} refreshed, "
            f"{failed_count} failed in {elapsed:.2f}s"
        )
        
        return refreshed_count
    
    def get_stats(self) -> Dict[str, Any]:
        """
        Get statistics about the current index state (thread-safe).
        
        Returns:
            Dict with keys: total_markets, events, fixtures, last_refresh,
            refresh_in_progress, and detailed metrics
        """
        # Snapshot metrics to avoid race conditions during read
        return {
            "total_markets": len(self.market_metadata),
            "events": len(self.event_lookup),
            "fixtures": self._fixture_count(),
            "last_refresh": self.last_refresh.isoformat() if self.last_refresh else None,
            "refresh_in_progress": self.refresh_in_progress,
            "metrics": self.metrics.copy()  # Shallow copy for thread safety
        }

