"""
Kalshi Market Index Builder - Stage 1 of Market Mapping Pipeline

Builds and maintains three parallel lookup structures:
- Lookup A: Composite key (sport, home, away, date) -> market tickers
- Lookup B: Title string list for fuzzy matching
- Lookup C: Event ticker -> all markets for that game
"""

import asyncio
from datetime import datetime, timezone
from typing import Dict, List, Tuple, Optional, Any, TypedDict
from zoneinfo import ZoneInfo
from collections import defaultdict

from src.utils.logger import get_logger
from .ticker_utils import (
    build_composite_key,
    detect_doubleheader,
    extract_team_codes_from_event_ticker,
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
    status: str
    yes_bid: Optional[int]
    yes_ask: Optional[int]
    no_bid: Optional[int]
    no_ask: Optional[int]


class MarketsResponse(TypedDict):
    """Type definition for get_markets response."""
    markets: List[MarketDict]
    cursor: Optional[str]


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


class StaleCloseTimeError(Exception):
    """Raised when market close time data cannot be trusted for trading."""


def _parse_close_time(value: Any) -> datetime:
    """Normalize SDK datetime objects and REST ISO strings to aware UTC."""
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError(f"unsupported close_time type: {type(value).__name__}")

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)

# Kalshi series tickers for sports we support
# Source: https://docs.kalshi.com/api-reference/market/get-series-list
# Updated: May 11, 2026 - Expanded to include all major sports categories
SUPPORTED_SERIES = [
    # ========== FOOTBALL ==========
    # US Professional Football
    "KXNFL",      # NFL - National Football League
    "KXNFLGAME",  # NFL Game outcomes
    "KXNFLSPREAD",# NFL Spreads
    "KXNFLTOTAL", # NFL Totals (over/under)
    "KXNFLPLAYER",# NFL Player props
    
    # US College Football
    "KXCFB",      # College Football
    "KXCFBGAME",  # College Football games
    "KXNCAAFGAME", # NCAA football games
    "KXUFLGAME",  # UFL games
    "KXCFBSPREAD",# College Football spreads
    "KXCFBTOTAL", # College Football totals
    
    # NFL Futures
    "KXNFLCHAMP", # NFL Championship winner
    "KXNFLDIVISION", # NFL Division winners
    "KXNFLPLAYOFF",  # NFL Playoff markets
    
    # ========== BASKETBALL ==========
    # US Professional Basketball
    "KXNBA",      # NBA - National Basketball Association
    "KXNBAGAME",  # NBA Game outcomes
    "KXNBASPREAD",# NBA Spreads
    "KXNBATOTAL", # NBA Totals
    "KXNBAPLAYER",# NBA Player props
    "KXWNBA",     # WNBA - Women's NBA
    "KXWNBAGAME", # WNBA games
    "KXEUROLEAGUEGAME", # EuroLeague games
    
    # US College Basketball
    "KXCBB",      # College Basketball
    "KXCBBGAME",  # College Basketball games
    "KXNCAAMBGAME", # NCAA men's basketball games
    "KXNCAAWBGAME", # NCAA women's basketball games
    "KXCBBSPREAD",# College Basketball spreads
    "KXCBBTOTAL", # College Basketball totals
    "KXMARCHMADNESS", # March Madness tournament
    
    # NBA Futures
    "KXNBACHAMP", # NBA Championship winner
    "KXNBACONFERENCE", # NBA Conference winners
    "KXNBAPLAYOFF",    # NBA Playoff markets
    
    # ========== BASEBALL ==========
    # US Professional Baseball
    "KXMLB",      # MLB - Major League Baseball
    "KXMLBGAME",  # MLB Game outcomes
    "KXNPBGAME",  # Japan NPB games
    "KXKBOGAME",  # Korea KBO games
    "KXMLBSPREAD",# MLB Run lines
    "KXMLBTOTAL", # MLB Totals
    "KXMLBPLAYER",# MLB Player props
    "KXMLBINNING",# MLB Inning markets
    
    # MLB Futures
    "KXMLBCHAMP", # MLB World Series winner
    "KXMLBDIVISION", # MLB Division winners
    "KXMLBPLAYOFF",  # MLB Playoff markets
    
    # ========== HOCKEY ==========
    # US/Canada Professional Hockey
    "KXNHL",      # NHL - National Hockey League
    "KXNHLGAME",  # NHL Game outcomes
    "KXAHLGAME",  # AHL games
    "KXKHLGAME",  # KHL games
    "KXIIHFGAME", # IIHF games
    "KXNHLSPREAD",# NHL Puck lines
    "KXNHLTOTAL", # NHL Totals
    "KXNHLPLAYER",# NHL Player props
    "KXNHLPERIOD",# NHL Period markets
    
    # NHL Futures
    "KXNHLCHAMP", # NHL Stanley Cup winner
    "KXNHLDIVISION", # NHL Division winners
    "KXNHLPLAYOFF",  # NHL Playoff markets
    
    # ========== SOCCER/FOOTBALL ==========
    # English Premier League
    "KXEPLGAME",  # EPL Game outcomes
    "KXEPLTOTAL", # EPL Total goals
    "KXEPLBTTS",  # EPL Both teams to score
    "KXEPLSPREAD",# EPL Spread/handicap
    "KXEPLGOAL",  # EPL Goal markets
    "KXEPLCHAMP", # EPL Championship winner
    
    # UEFA Champions League
    "KXUCL",      # Champions League
    "KXUCLGAME",  # UCL Game outcomes
    "KXUCLTOTAL", # UCL Totals
    "KXUCLCHAMP", # UCL Winner
    "KXUEFAGAME", # UEFA game outcomes
    
    # Other European Leagues
    "KXLALIGA",   # La Liga (Spain)
    "KXLALIGAGAME", # La Liga games
    "KXLALIGACHAMP", # La Liga winner
    "KXBUNDESLIGA", # Bundesliga (Germany)
    "KXBUNDESLIGAGAME", # Bundesliga games
    "KXSERIEA",   # Serie A (Italy)
    "KXSERIEAGAME", # Serie A games
    "KXLIGUE1",   # Ligue 1 (France)
    "KXLIGUE1GAME", # Ligue 1 games
    
    # North American Soccer
    "KXMLSGAME",  # MLS (Major League Soccer)
    "KXMLSTOTAL", # MLS Totals
    "KXMLSCHAMP", # MLS Cup winner
    
    # International Soccer
    "KXWORLDCUP", # FIFA World Cup
    "KXEURO",     # UEFA European Championship
    "KXCOPAMERICA", # Copa America
    
    # ========== TENNIS ==========
    "KXTENNIS",   # Tennis general
    "KXTENNISGAME", # Tennis match outcomes
    "KXTENNISSET",  # Tennis set markets
    "KXATPMATCH",    # ATP match outcomes
    "KXWTAMATCH",    # WTA match outcomes
    "KXATPCHALLENGERMATCH", # ATP Challenger matches
    "KXWTACHALLENGERMATCH", # WTA Challenger matches
    "KXITFMATCH",     # ITF men's matches
    "KXITFWMATCH",    # ITF women's matches
    "KXDAVISCUPMATCH", # Davis Cup matches
    "KXUNITEDCUPMATCH", # United Cup matches
    "KXUSOPENTENNIS", # US Open
    "KXWIMBLEDON",    # Wimbledon
    "KXFRENCHOPEN",   # French Open
    "KXAUSTRALIANOPEN", # Australian Open
    "KXATPTOUR",      # ATP Tour events
    "KXWTATOUR",      # WTA Tour events
    
    # ========== GOLF ==========
    "KXGOLF",     # Golf general
    "KXGOLFH2H",  # Golf head-to-head
    "KXPGATOUR",  # PGA Tour events
    "KXPGAH2H",   # PGA head-to-head
    "KXMASTERS",  # The Masters
    "KXUSOPEN",   # US Open Golf
    "KXPGACHAMP", # PGA Championship
    "KXBRITISHOPEN", # The Open Championship
    "KXRYDERCUP",    # Ryder Cup
    "KXLIVGOLF",     # LIV Golf
    "KXLIVH2H",      # LIV head-to-head
    "KXTGLMATCH",    # TGL matches
    
    # ========== COMBAT SPORTS ==========
    # UFC/MMA
    "KXUFC",      # UFC general
    "KXUFCFIGHT", # UFC fight outcomes
    "KXDWCS79",   # Dana White's Contender Series event-specific fights
    "KXUFCMETHOD",# UFC method of victory
    "KXUFCROUND", # UFC round markets
    "KXMMA",      # MMA general
    
    # Boxing
    "KXBOXING",   # Boxing general
    "KXBOXINGFIGHT", # Boxing match outcomes
    "KXBOXINGMETHOD", # Boxing method of victory
    
    # ========== ESPORTS ==========
    "KXESPORTS",  # Esports general
    "KXLEAGUEOFLEGENDS", # League of Legends
    "KXLOL",      # LoL abbreviation
    "KXLOLGAME",
    "KXLOLMAP",
    "KXDOTA2",    # Dota 2
    "KXDOTA2GAME",
    "KXDOTA2MAP",
    "KXCSGO",     # Counter-Strike: GO
    "KXCS2GAME",
    "KXCS2MAP",
    "KXVALORANT", # Valorant
    "KXVALORANTGAME",
    "KXVALORANTMAP",
    "KXOVERWATCH",# Overwatch
    "KXOWGAME",
    "KXCALLOFDUTY", # Call of Duty
    "KXCODGAME",
    "KXCODMAP",
    "KXROCKETLEAGUEGAME",
    "KXR6GAME",
    "KXR6MAP",
        
    # Cricket
    "KXCRICKET",  # Cricket general
    "KXCRICKETMATCH", # Cricket matches
    "KXIPL",      # Indian Premier League
    "KXIPLGAME",
    "KXT20MATCH",
    "KXODIMATCH",
    "KXTESTMATCH",
    "KXWT20MATCH",
    "KXWODIMATCH",
    "KXWTESTMATCH",

    # Rugby
    "KXRUGBY",
    "KXRUGBYNRLMATCH",
    "KXRUGBYGPREMMATCH",
    "KXRUGBYFRA14MATCH",
    "KXRUGBYESLMATCH",
    "KXSIXNATIONSMATCH",

    # Other current Kalshi sports categories that need title/ticker matching
    "KXAFLGAME",      # Aussie Rules
    "KXLAXGAME",      # Lacrosse
    "KXPLLGAME",      # Premier Lacrosse League
    "KXDARTSMATCH",   # Darts
    "KXCHESSGAME",    # Chess games
    "KXCHESSMATCH",   # Chess matches
    "KXF1RACE",       # Formula 1 race markets
    "KXF1H2H",        # Formula 1 head-to-head
    "KXNASCARRACE",   # NASCAR race markets
    "KXNASCARH2H",    # NASCAR head-to-head
    "KXINDYCARRACE",  # IndyCar race markets
    "KXMOTOGPRACE",   # MotoGP race markets
    
]


class KalshiMarketIndex:
    """
    Maintains an in-memory index of all open Kalshi sports markets.
    
    This index is built at startup and refreshed periodically to enable
    fast O(1) lookups during live trading.
    """
    
    def __init__(
        self,
        kalshi_client,
        supported_series: Optional[List[str]] = None,
    ):
        """
        Initialize the market index.
        
        Args:
            kalshi_client: Authenticated Kalshi API client
            supported_series: Optional subset of series to index. When omitted,
                all series understood by the matching engine are indexed.
        """
        self.client = kalshi_client
        self.supported_series = (
            None if supported_series is None else tuple(supported_series)
        )
        
        # Lookup A: Composite key -> list of market tickers
        # Key: (series_ticker, away_code, home_code, game_date_ET, game_number)
        # Value: List of market ticker strings
        # NOTE: Uses 5-tuple format to support doubleheaders (game_number=1 or 2)
        # For single games, game_number=1 (default)
        self.composite_lookup: Dict[Tuple[str, str, str, str, int], List[str]] = {}
        
        # Lookup B: Flat list of (title, ticker) for fuzzy matching
        # Stored as a list because RapidFuzz expects a sequence.
        self.title_list: List[Tuple[str, str]] = []
        
        # Lookup C: Event ticker -> all markets for that game
        # Key: event_ticker (e.g., "KXNBA-26MAY11GSWMEM")
        # Value: List of market tickers under that event
        self.event_lookup: Dict[str, List[str]] = defaultdict(list)
        
        # Metadata for each market (for staleness checks and debugging)
        # Key: market ticker
        # Value: {close_time_utc, event_ticker, title, series_ticker}
        self.market_metadata: Dict[str, dict] = {}
        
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
                self.composite_lookup = staging["composite_lookup"]
                self.title_list = staging["title_list"]
                self.event_lookup = staging["event_lookup"]
                self.market_metadata = staging["market_metadata"]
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
                f"Lookup stats - Composite keys: {len(self.composite_lookup)}, "
                f"Titles: {len(self.title_list)}, "
                f"Events: {len(self.event_lookup)}"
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

    async def _build_staging_index(self) -> Dict[str, Any]:
        """
        Populate fresh lookup structures without disturbing the active index.

        Returns:
            Dict with composite_lookup, title_list, event_lookup, market_metadata
        """
        composite_lookup: Dict[Tuple[str, str, str, str, int], List[str]] = {}
        title_list: List[Tuple[str, str]] = []
        event_lookup: Dict[str, List[str]] = defaultdict(list)
        market_metadata: Dict[str, dict] = {}

        self.metrics["markets_by_series"] = {}
        self.metrics["series_with_zero_markets"] = []
        self.metrics["invalid_markets_filtered"] = 0
        self.metrics["pagination_stats"]["total_pages_fetched"] = 0
        self.metrics["pagination_stats"]["series_with_pagination"] = []

        series_tickers = (
            SUPPORTED_SERIES
            if self.supported_series is None
            else self.supported_series
        )
        for series_ticker in series_tickers:
            try:
                seen_tickers: set[str] = set()
                markets = await self._fetch_all_markets_for_series(
                    series_ticker, seen_tickers
                )
                processed = self._process_markets(
                    markets,
                    series_ticker,
                    composite_lookup,
                    title_list,
                    event_lookup,
                    market_metadata,
                )
                self.metrics["markets_by_series"][series_ticker] = processed

                if processed == 0:
                    self.metrics["series_with_zero_markets"].append(series_ticker)
                    logger.debug(f"No markets found for {series_ticker}")
                else:
                    logger.info(f"Indexed {processed} markets from {series_ticker}")

            except Exception as e:
                logger.error(f"Failed to fetch markets for {series_ticker}: {e}")
                self.metrics["markets_by_series"][series_ticker] = 0
                self.metrics["series_with_zero_markets"].append(series_ticker)
                continue

        title_list.sort(key=lambda x: x[0])

        return {
            "composite_lookup": composite_lookup,
            "title_list": title_list,
            "event_lookup": dict(event_lookup),
            "market_metadata": market_metadata,
        }
    
    async def _fetch_all_markets_for_series(
        self,
        series_ticker: str,
        seen_tickers: set[str],
    ) -> List[MarketDict]:
        """
        Fetch all open markets for a given series, handling pagination.
        
        Args:
            series_ticker: Series to fetch (e.g., "KXNBA")
            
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
        if page > 1:
            self.metrics["pagination_stats"]["series_with_pagination"].append({
                "series": series_ticker,
                "pages": page,
                "total_markets": len(all_markets)
            })
        
        if all_markets:
            logger.info(
                f"Fetched total of {len(all_markets)} valid markets for {series_ticker} "
                f"across {page} page(s)"
            )
        
        return all_markets
    
    def _process_markets(
        self,
        markets: List[MarketDict],
        series_ticker: str,
        composite_lookup: Dict[Tuple[str, str, str, str, int], List[str]],
        title_list: List[Tuple[str, str]],
        event_lookup: Dict[str, List[str]],
        market_metadata: Dict[str, dict],
    ) -> int:
        """
        Process a batch of markets and add them to all three lookup structures.
        
        Args:
            markets: List of validated market dicts from Kalshi API
            series_ticker: The series these markets belong to
            composite_lookup: Target composite key index
            title_list: Target title list for fuzzy matching
            event_lookup: Target event ticker index
            market_metadata: Target market metadata store
            
        Returns:
            Number of markets successfully processed
        """
        processed_count = 0
        
        for market in markets:
            try:
                ticker = market["ticker"]
                
                event_ticker = market["event_ticker"]
                title = market["title"]
                close_time_value = market["close_time"]
                
                # Parse close_time to UTC datetime
                try:
                    close_time_utc = _parse_close_time(close_time_value)
                except (ValueError, AttributeError, TypeError) as e:
                    logger.warning(
                        f"Invalid close_time format for {ticker}: {close_time_value} - {e}"
                    )
                    continue
                
                # Prefer the scheduled game date encoded in the event ticker (YYMMMDD).
                # close_time can roll into the next ET calendar day for late games.
                close_time_et = close_time_utc.astimezone(ET)
                close_date_et = close_time_et.strftime("%Y-%m-%d")
                ticker_date_et = parse_game_date_from_event_ticker(event_ticker)
                game_date_et = ticker_date_et or close_date_et

                if ticker_date_et and ticker_date_et != close_date_et:
                    logger.debug(
                        f"Using ticker game date {ticker_date_et} for {ticker} "
                        f"(close_time ET date was {close_date_et})"
                    )
                
                # Store metadata
                market_metadata[ticker] = {
                    "close_time_utc": close_time_utc,
                    "close_time_refreshed_at": datetime.now(timezone.utc),
                    "event_ticker": event_ticker,
                    "title": title,
                    "series_ticker": series_ticker,
                    "game_date_et": game_date_et,
                    "game_number": detect_doubleheader(event_ticker, title)
                }
                
                # Add to Lookup C (event_ticker -> markets)
                event_lookup[event_ticker].append(ticker)
                
                # Add to Lookup B (title list for fuzzy matching)
                title_list.append((title, ticker))
                
                # Try to add to Lookup A (composite key)
                # This requires parsing team codes from the ticker
                composite_key = self._extract_composite_key(
                    ticker, event_ticker, series_ticker, game_date_et, title
                )
                
                if composite_key:
                    self._register_composite_lookup(
                        composite_key=composite_key,
                        ticker=ticker,
                        event_ticker=event_ticker,
                        title=title,
                        composite_lookup=composite_lookup,
                        market_metadata=market_metadata,
                    )
                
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
    
    def _register_composite_lookup(
        self,
        composite_key: Tuple[str, str, str, str, int],
        ticker: str,
        event_ticker: str,
        title: str,
        composite_lookup: Dict[Tuple[str, str, str, str, int], List[str]],
        market_metadata: Dict[str, dict],
    ) -> None:
        """Register a market under its series key and canonical sport-family aliases."""
        from .individual_sports import canonical_sports_for_series

        series, away_code, home_code, game_date_et, game_number = composite_key
        lookup_keys = {composite_key}
        for canonical in canonical_sports_for_series(series):
            lookup_keys.add(
                (canonical, away_code, home_code, game_date_et, game_number)
            )

        for key in lookup_keys:
            if key not in composite_lookup:
                composite_lookup[key] = []
            else:
                existing_tickers = composite_lookup[key]
                existing_events = set(
                    market_metadata.get(t, {}).get("event_ticker", "")
                    for t in existing_tickers
                )

                if event_ticker not in existing_events:
                    logger.warning(
                        f"Composite key collision detected: {key}. "
                        f"New event: {event_ticker}, existing events: {existing_events}. "
                        f"This may indicate a doubleheader that wasn't properly detected. "
                        f"Title: '{title}'"
                    )

            composite_lookup[key].append(ticker)
    
    def _extract_composite_key(
        self, 
        ticker: str, 
        event_ticker: str,
        series_ticker: str,
        game_date_et: str,
        title: str = ""
    ) -> Optional[Tuple[str, str, str, str, int]]:
        """
        Extract composite key (series, away, home, date, game_number) from ticker.
        
        Uses shared ticker_utils module to avoid code duplication.
        
        **IMPORTANT: Kalshi uses AWAY-HOME order in event tickers**
        Example: KXNBA-26FEB07GSWLAL = "GSW at LAL" (GSW away, LAL home)
        
        **ENHANCED: Now detects doubleheaders and assigns game_number**
        **ENHANCED: Now filters low-confidence extractions (< 0.70)**
        
        Args:
            ticker: Full market ticker
            event_ticker: Parent event ticker
            series_ticker: Series (KXNBA, etc.)
            game_date_et: Game date in ET (YYYY-MM-DD)
            title: Market title (optional, helps with doubleheader detection)
            
        Returns:
            Tuple of (series, away_code, home_code, date, game_number) or None if can't parse
            **Note: Returns AWAY, HOME order to match Kalshi's ticker convention**
        """
        try:
            # Use shared utility to extract team codes
            # Returns (away_code, home_code) to match Kalshi's AWAY-HOME order
            result = extract_team_codes_from_event_ticker(
                event_ticker,
                market_tickers=[ticker]
            )
            
            away_code = result.away_code
            home_code = result.home_code
            confidence = result.confidence
            
            # CRITICAL: Filter out low-confidence extractions
            # Confidence threshold: 0.70 (MEDIUM or higher)
            # This prevents ambiguous splits from polluting the index
            if not away_code or not home_code:
                logger.debug(f"Failed to extract team codes from {ticker}")
                return None
            
            if confidence < 0.70:
                logger.warning(
                    f"Skipping {ticker}: confidence {confidence:.2f} too low "
                    f"(method: {result.method}, details: {result.details})"
                )
                return None
            
            game_number = detect_doubleheader(event_ticker, title)
            
            # Build composite key with game_number
            return (series_ticker, away_code, home_code, game_date_et, game_number)
            
        except Exception as e:
            logger.debug(f"Failed to extract composite key from {ticker}: {e}")
            return None
    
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
        logger.info(f"  Composite Keys: {len(self.composite_lookup)}")
        logger.info(f"  Title Entries: {len(self.title_list)}")
        logger.info(f"  Event Groups: {len(self.event_lookup)}")
        
        logger.info("=" * 60)

    
    def lookup_by_composite_key(
        self, 
        series: str, 
        away_code: str, 
        home_code: str, 
        game_date_et: str,
        game_number: int = 1
    ) -> List[str]:
        """
        Tier 1 lookup: Direct composite key match.
        
        **IMPORTANT: Uses AWAY-HOME order to match Kalshi's ticker convention**
        **ENHANCED: Now supports doubleheaders via game_number parameter**
        
        Args:
            series: Series ticker (KXNBA, etc.)
            away_code: Away team code (GSW, etc.) - road team
            home_code: Home team code (LAL, etc.) - home team
            game_date_et: Game date in ET (YYYY-MM-DD format)
            game_number: Game number for doubleheaders (1 or 2, default=1)
            
        Returns:
            List of market tickers, or empty list if no match
            
        Examples:
            >>> # Single game
            >>> lookup_by_composite_key("KXNBA", "GSW", "LAL", "2026-02-07")
            ["KXNBA-26FEB07GSWLAL-GSW", "KXNBA-26FEB07GSWLAL-LAL"]
            
            >>> # Doubleheader - Game 1
            >>> lookup_by_composite_key("KXMLB", "NYY", "BOS", "2026-07-04", game_number=1)
            ["KXMLB-26JUL041300NYYBOS-NYY", "KXMLB-26JUL041300NYYBOS-BOS"]
            
            >>> # Doubleheader - Game 2
            >>> lookup_by_composite_key("KXMLB", "NYY", "BOS", "2026-07-04", game_number=2)
            ["KXMLB-26JUL041900NYYBOS-NYY", "KXMLB-26JUL041900NYYBOS-BOS"]
        """
        key = (series, away_code, home_code, game_date_et, game_number)
        composite_lookup = self.composite_lookup
        return list(composite_lookup.get(key, ()))
    
    def get_title_list(self) -> List[Tuple[str, str]]:
        """
        Get the title list for Tier 2 fuzzy matching.
        
        Returns:
            Snapshot list of (title, ticker) tuples
        """
        return list(self.title_list)
    
    def lookup_by_event_ticker(self, event_ticker: str) -> List[str]:
        """
        Lookup C: Get all markets for a given event.
        
        Args:
            event_ticker: Event ticker (e.g., "KXNBA-26MAY11GSWMEM")
            
        Returns:
            List of market tickers for that event
        """
        event_lookup = self.event_lookup
        return list(event_lookup.get(event_ticker, ()))
    
    def get_market_metadata(self, ticker: str) -> Optional[Dict[str, Any]]:
        """
        Get metadata for a specific market ticker.
        
        Args:
            ticker: Market ticker
            
        Returns:
            Metadata dict with keys: close_time_utc, event_ticker, title, 
            series_ticker, game_date_et. Returns None if not found.
        """
        market_metadata = self.market_metadata
        meta = market_metadata.get(ticker)
        return dict(meta) if meta is not None else None
    
    def get_todays_events(self) -> List[Dict[str, Any]]:
        """
        Get all events for today (for cache warming).
        
        Returns:
            List of event dicts with keys: event_ticker, game_date_et, tickers
        """
        today_et = datetime.now(ET).strftime("%Y-%m-%d")
        
        events = []
        seen_event_tickers = set()
        
        for ticker, metadata in self.market_metadata.items():
            if metadata['game_date_et'] == today_et:
                event_ticker = metadata['event_ticker']
                
                if event_ticker not in seen_event_tickers:
                    seen_event_tickers.add(event_ticker)
                    
                    events.append({
                        "event_ticker": event_ticker,
                        "game_date_et": today_et,
                        "tickers": self.lookup_by_event_ticker(event_ticker),
                        "series": metadata['series_ticker'],
                        "game_number": metadata.get("game_number", 1)
                    })
        
        return events
    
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
                        close_time_value = market_data["close_time"]
                        try:
                            close_time_utc = _parse_close_time(close_time_value)
                        except (ValueError, AttributeError, TypeError) as e:
                            logger.warning(
                                f"Invalid close_time format for {ticker}: {close_time_value}"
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
    
    async def refresh_close_times_for_event(self, event_ticker: str) -> int:
        """
        Refresh close times for all markets under a specific event.
        
        This is useful when you know a specific game's markets need fresh close times.
        
        Args:
            event_ticker: Event ticker (e.g., "KXNBA-26MAY11GSWLAL")
            
        Returns:
            Number of markets refreshed
            
        Example:
            >>> # Refresh close times for all markets in a game
            >>> await index.refresh_close_times_for_event("KXNBA-26MAY11GSWLAL")
        """
        tickers = self.event_lookup.get(event_ticker, [])
        
        if not tickers:
            logger.warning(f"No markets found for event {event_ticker}")
            return 0
        
        logger.info(f"Refreshing close times for {len(tickers)} markets in event {event_ticker}")
        return await self.refresh_close_times(tickers)
    
    async def start_periodic_refresh(self, interval_hours: int = 2, close_time_only: bool = False) -> None:
        """
        Start a background task that refreshes the index periodically.
        
        **ENHANCED**: Now supports lightweight close-time-only refreshes.
        
        Args:
            interval_hours: How often to refresh (default: 2 hours)
            close_time_only: If True, only refresh close times (faster).
                           If False, do full index rebuild (slower but complete).
                           
        Recommendation:
            - Use close_time_only=True for frequent refreshes (every 30-60 min)
            - Use close_time_only=False for infrequent refreshes (every 2-4 hours)
            - Or run both: close times every 30min, full rebuild every 4h
        """
        while True:
            try:
                await asyncio.sleep(interval_hours * 3600)
                
                if close_time_only:
                    logger.info(f"Starting scheduled close time refresh (every {interval_hours}h)")
                    await self.refresh_close_times()
                else:
                    logger.info(f"Starting scheduled full index refresh (every {interval_hours}h)")
                    await self.build_index()
                
            except asyncio.CancelledError:
                logger.info("Periodic refresh task cancelled")
                break
            except Exception as e:
                logger.error(f"Error in periodic refresh: {e}", exc_info=True)
                # Continue running despite errors
                continue
    
    def get_stats(self) -> Dict[str, Any]:
        """
        Get statistics about the current index state (thread-safe).
        
        Returns:
            Dict with keys: total_markets, composite_keys, title_entries, 
            events, last_refresh, refresh_in_progress, and detailed metrics
        """
        # Snapshot metrics to avoid race conditions during read
        return {
            "total_markets": len(self.market_metadata),
            "composite_keys": len(self.composite_lookup),
            "title_entries": len(self.title_list),
            "events": len(self.event_lookup),
            "last_refresh": self.last_refresh.isoformat() if self.last_refresh else None,
            "refresh_in_progress": self.refresh_in_progress,
            "metrics": self.metrics.copy()  # Shallow copy for thread safety
        }
    
    def get_metrics(self) -> Dict[str, Any]:
        """
        Get detailed metrics about index builds and performance (thread-safe).
        
        Returns:
            Dict with detailed metrics including:
            - Build performance (duration, avg, min, max)
            - Market counts by series
            - Series with zero markets
            - Pagination statistics
            - Invalid market counts
        """
        # Return deep copy to prevent external modification
        import copy
        return copy.deepcopy(self.metrics)
    
    def get_series_report(self) -> Dict[str, Any]:
        """
        Get a detailed report on series performance.
        
        Useful for identifying series to remove or optimize.
        
        Returns:
            Dict with series analysis including:
            - Top series by market count
            - Series with zero markets
            - Series requiring pagination
            - Recommendations for optimization
        """
        total_markets = len(self.market_metadata)
        zero_markets = self.metrics["series_with_zero_markets"]
        
        # Calculate series efficiency
        sorted_series = sorted(
            self.metrics["markets_by_series"].items(),
            key=lambda x: x[1],
            reverse=True
        )
        
        series_count = len(
            SUPPORTED_SERIES
            if self.supported_series is None
            else self.supported_series
        )
        return {
            "total_series": series_count,
            "series_with_markets": series_count - len(zero_markets),
            "series_with_zero_markets": len(zero_markets),
            "zero_market_series_list": zero_markets,
            "top_10_series": [
                {
                    "series": series,
                    "markets": count,
                    "percentage": (count / total_markets * 100) if total_markets > 0 else 0
                }
                for series, count in sorted_series[:10]
            ],
            "bottom_10_series": [
                {
                    "series": series,
                    "markets": count
                }
                for series, count in sorted_series[-10:]
            ],
            "series_with_pagination": self.metrics["pagination_stats"]["series_with_pagination"],
            "recommendations": {
                "consider_removing": zero_markets,
                "potential_time_savings_seconds": len(zero_markets) * 0.5,  # Estimate
                "high_value_series": [s for s, c in sorted_series[:20]]  # Top 20
            }
        }
