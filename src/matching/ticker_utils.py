"""
Ticker Utilities - Shared functions for parsing Kalshi tickers

Provides common utilities for extracting team codes and other information
from Kalshi ticker formats to avoid code duplication.

**PERFORMANCE OPTIMIZATION**: Results are cached to avoid re-parsing the same tickers.
"""

from datetime import datetime
from typing import Optional, Tuple, List, NamedTuple
from functools import lru_cache
from zoneinfo import ZoneInfo
from src.utils.logger import get_logger

logger = get_logger(__name__)
ET = ZoneInfo("America/New_York")

# ============================================================================
# CACHE CONFIGURATION
# ============================================================================

# Cache size for team code extraction
# Typical bot session might see 100-500 unique event tickers
# LRU cache automatically evicts least recently used entries
TEAM_CODE_CACHE_SIZE = 1000

# Cache statistics (for monitoring)
_cache_stats = {
    "hits": 0,
    "misses": 0,
    "total_calls": 0
}

# Cache storage for extraction results with confidence
_team_code_cache_with_confidence = {}


# ============================================================================
# CONFIDENCE SCORE SYSTEM
# ============================================================================

class ExtractionResult(NamedTuple):
    """
    Result of team code extraction with confidence score.
    
    Attributes:
        away_code: Away team code (or None if extraction failed)
        home_code: Home team code (or None if extraction failed)
        confidence: Confidence score (0.0 to 1.0)
        method: Method used for extraction
        details: Additional details about the extraction
    """
    away_code: Optional[str]
    home_code: Optional[str]
    confidence: float
    method: str
    details: str


# Confidence score thresholds
CONFIDENCE_HIGH = 0.95      # Market ticker suffixes + database validation
CONFIDENCE_GOOD = 0.85      # Database resolution + validation
CONFIDENCE_MEDIUM = 0.70    # Length-based split (unambiguous)
CONFIDENCE_LOW = 0.50       # Ambiguous case resolved
CONFIDENCE_NONE = 0.0       # Extraction failed


# ============================================================================
# CACHE HELPER FUNCTIONS
# ============================================================================

def _get_cached_team_codes_with_confidence(cache_key: Tuple) -> Optional[ExtractionResult]:
    """
    Retrieve result with confidence from cache.
    
    Returns None if not in cache.
    """
    return _team_code_cache_with_confidence.get(cache_key)


def _set_cached_team_codes_with_confidence(cache_key: Tuple, result: ExtractionResult) -> None:
    """
    Store result with confidence in cache.
    
    Args:
        cache_key: Cache key tuple
        result: ExtractionResult to store
    """
    _team_code_cache_with_confidence[cache_key] = result


# ============================================================================
# MAIN EXTRACTION FUNCTION
# ============================================================================

def extract_team_codes_from_event_ticker(
    event_ticker: str,
    market_tickers: Optional[List[str]] = None
) -> ExtractionResult:
    """
    Extract team codes from Kalshi event ticker with confidence score.
    
    **RETURNS ExtractionResult with confidence score and method details.**
    
    **PERFORMANCE**: This function is cached to avoid re-parsing the same tickers.
    Cache key is (event_ticker, tuple(sorted(market_tickers))) for deterministic results.
    
    Confidence Levels:
    - 0.95 (HIGH): Market ticker suffixes + database validation
    - 0.85 (GOOD): Database resolution + validation
    - 0.70 (MEDIUM): Length-based split (unambiguous like 6-char)
    - 0.50 (LOW): Ambiguous case resolved (use with caution)
    - 0.00 (NONE): Extraction failed
    
    Event ticker format: KXNBA-26MAY11GSWLAL
    After date (26MAY11), the rest is team codes concatenated.
    
    **VERIFIED: Kalshi uses AWAY-HOME order (road team first, home team second)**
    
    Examples from real Kalshi markets:
    - KXNBAGAME-26FEB07GSWLAL = "GSW at LAL" (3+3 chars, NBA)
    - KXNBAGAME-26JAN19MIAGSW = "MIA at GSW" (3+3 chars, NBA)
    - KXNFL1QSPREAD-26JAN25NEDEN = "NE at DEN" (2+3 chars, NFL)
    - KXNFLGAME-26JAN11SFPHI = "SF at PHI" (2+3 chars, NFL)
    
    Source: https://kalshi.com/markets/kx/m/kxnbagame-26feb07gswlal
    
    This matches standard sports notation: "Away at Home"
    
    **STRATEGY**: Prioritize market ticker suffixes (most reliable), then fall back
    to length-based splitting with verified patterns.
    
    This is the canonical implementation used by both market_index.py
    and side_assigner.py to avoid code duplication.
    
    Args:
        event_ticker: Event ticker (e.g., "KXNBA-26MAY11GSWLAL")
        market_tickers: Optional list of market tickers to help determine split
                       (e.g., ["KXNBA-26MAY11GSWLAL-GSW", "KXNBA-26MAY11GSWLAL-LAL"])
                       **HIGHLY RECOMMENDED** for ambiguous cases
        
    Returns:
        ExtractionResult with:
        - away_code: Away team code (or None if extraction failed)
        - home_code: Home team code (or None if extraction failed)
        - confidence: Confidence score (0.0 to 1.0)
        - method: Method used for extraction
        - details: Additional details about the extraction
        
    Examples:
        >>> # High confidence (market tickers + validation)
        >>> result = extract_team_codes_from_event_ticker(
        ...     "KXNBA-26FEB07GSWLAL",
        ...     ["...-GSW", "...-LAL"]
        ... )
        >>> result.away_code
        'GSW'
        >>> result.home_code
        'LAL'
        >>> result.confidence
        0.95
        >>> result.method
        'market_suffixes'
        
        >>> # Medium confidence (unambiguous split)
        >>> result = extract_team_codes_from_event_ticker("KXNBA-26FEB07GSWLAL")
        >>> result.confidence
        0.70
        >>> result.method
        'length_based_6char'
        
        >>> # Filter by confidence
        >>> result = extract_team_codes_from_event_ticker(event_ticker, markets)
        >>> if result.confidence >= 0.80:
        ...     execute_trade(result.away_code, result.home_code)
    """
    # Convert market_tickers to tuple for cache key (lists aren't hashable)
    # Sort for deterministic cache key regardless of input order
    cache_key = (event_ticker, tuple(sorted(market_tickers)) if market_tickers else None)
    
    # Check cache first
    global _cache_stats
    _cache_stats["total_calls"] += 1
    
    cached_result = _get_cached_team_codes_with_confidence(cache_key)
    if cached_result is not None:
        _cache_stats["hits"] += 1
        logger.debug(f"Cache HIT for {event_ticker}")
        return cached_result
    
    _cache_stats["misses"] += 1
    logger.debug(f"Cache MISS for {event_ticker}")
    
    # Cache miss - perform extraction
    result = _extract_team_codes_uncached_with_confidence(event_ticker, market_tickers)
    
    # Store in cache
    _set_cached_team_codes_with_confidence(cache_key, result)
    
    return result


def _extract_team_codes_uncached_with_confidence(
    event_ticker: str,
    market_tickers: Optional[List[str]] = None
) -> ExtractionResult:
    """
    Internal uncached implementation with confidence scoring.
    
    This wraps the existing extraction logic and adds confidence scores
    based on the method used and validation results.
    
    Returns:
        ExtractionResult with confidence score
    """
    # Call the existing extraction function
    away_code, home_code = _extract_team_codes_uncached(event_ticker, market_tickers)
    
    # If extraction failed, return NONE confidence
    if not away_code or not home_code:
        return ExtractionResult(
            away_code=None,
            home_code=None,
            confidence=CONFIDENCE_NONE,
            method="failed",
            details="Team code extraction failed"
        )
    
    # Determine confidence based on extraction method
    # We need to re-analyze how the extraction was done
    
    try:
        parts = event_ticker.split("-")
        if len(parts) < 2:
            return ExtractionResult(
                away_code=None,
                home_code=None,
                confidence=CONFIDENCE_NONE,
                method="failed",
                details="Invalid event ticker format"
            )
        
        date_and_teams = parts[1]
        if len(date_and_teams) < 7:
            return ExtractionResult(
                away_code=None,
                home_code=None,
                confidence=CONFIDENCE_NONE,
                method="failed",
                details="Event ticker too short"
            )
        
        team_codes = date_and_teams[7:]
        team_codes_len = len(team_codes)
        
        # Extract sport for database validation
        sport = parts[0] if parts else None
        
        # Determine confidence based on method used
        
        # Method 1: Market ticker suffixes (HIGHEST confidence)
        if market_tickers:
            suffixes = set()
            for ticker in market_tickers:
                suffix = extract_ticker_suffix(ticker)
                if suffix:
                    suffixes.add(suffix)
            
            if len(suffixes) == 2 and away_code in suffixes and home_code in suffixes:
                # Validated against market tickers
                # Check if also validated against database
                try:
                    from .team_code_database import validate_split_with_database
                    is_valid, _ = validate_split_with_database(away_code, home_code, sport)
                    
                    if is_valid:
                        return ExtractionResult(
                            away_code=away_code,
                            home_code=home_code,
                            confidence=CONFIDENCE_HIGH,
                            method="market_suffixes",
                            details="Validated against market tickers and database"
                        )
                    else:
                        return ExtractionResult(
                            away_code=away_code,
                            home_code=home_code,
                            confidence=CONFIDENCE_LOW,
                            method="market_suffixes_no_db",
                            details="Validated against market tickers (no database validation)"
                        )
                except ImportError:
                    return ExtractionResult(
                        away_code=away_code,
                        home_code=home_code,
                        confidence=CONFIDENCE_LOW,
                        method="market_suffixes_no_db",
                        details="Validated against market tickers (database not available)"
                    )
        
        # Method 2: Database resolution (GOOD confidence)
        if team_codes_len == 5:  # Ambiguous case
            try:
                from .team_code_database import (
                    resolve_ambiguous_split,
                    validate_split_with_database
                )
                
                # Check if this was resolved via database
                is_valid, _ = validate_split_with_database(away_code, home_code, sport)
                
                if is_valid:
                    return ExtractionResult(
                        away_code=away_code,
                        home_code=home_code,
                        confidence=CONFIDENCE_GOOD,
                        method="database_resolution",
                        details=f"Resolved {team_codes_len}-char split using team code database"
                    )
            except ImportError:
                pass
        
        # Method 3: Unambiguous length-based split (MEDIUM confidence)
        if team_codes_len == 6:
            return ExtractionResult(
                away_code=away_code,
                home_code=home_code,
                confidence=CONFIDENCE_MEDIUM,
                method="length_based_6char",
                details="Unambiguous 6-char split (3+3)"
            )
        
        if team_codes_len == 4:
            return ExtractionResult(
                away_code=away_code,
                home_code=home_code,
                confidence=CONFIDENCE_MEDIUM,
                method="length_based_4char",
                details="Unambiguous 4-char split (2+2)"
            )
        
        # Method 4: Ambiguous case resolved (LOW confidence)
        if team_codes_len in [5, 7]:
            return ExtractionResult(
                away_code=away_code,
                home_code=home_code,
                confidence=CONFIDENCE_LOW,
                method=f"ambiguous_{team_codes_len}char",
                details=f"Ambiguous {team_codes_len}-char split resolved"
            )
        
        # Default: extraction succeeded but method unclear
        return ExtractionResult(
            away_code=away_code,
            home_code=home_code,
            confidence=CONFIDENCE_MEDIUM,
            method="length_based",
            details=f"Length-based split ({team_codes_len} chars)"
        )
        
    except Exception as e:
        logger.error(f"Error determining confidence for {event_ticker}: {e}")
        return ExtractionResult(
            away_code=away_code,
            home_code=home_code,
            confidence=CONFIDENCE_LOW,
            method="unknown",
            details=f"Extraction succeeded but confidence determination failed: {e}"
        )


def _extract_team_codes_uncached(
    event_ticker: str,
    market_tickers: Optional[List[str]] = None
) -> Tuple[Optional[str], Optional[str]]:
    """
    Internal uncached implementation of team code extraction.
    
    This is the actual parsing logic - called only on cache misses.
    See extract_team_codes_from_event_ticker() for full documentation.
    """
    try:
        # Event ticker format: KXNBA-26MAY11GSWMEM
        parts = event_ticker.split("-")
        if len(parts) < 2:
            logger.debug(f"Invalid event ticker format: {event_ticker}")
            return None, None
        
        date_and_teams = parts[1]
        
        # Date is first 7 chars: 26MAY11 (YYMMMDD)
        if len(date_and_teams) < 7:
            logger.debug(f"Event ticker too short: {event_ticker}")
            return None, None
        
        team_codes = team_codes_segment_after_date(date_and_teams)
        
        if not team_codes:
            logger.debug(f"No team codes found in: {event_ticker}")
            return None, None
        
        # Strategy 1: Use market ticker suffixes if provided (PREFERRED METHOD)
        # This is the most reliable way to split team codes
        if market_tickers:
            suffixes = set()
            for ticker in market_tickers:
                suffix = extract_ticker_suffix(ticker)
                if suffix:
                    suffixes.add(suffix)
            
            # Validate we have exactly 2 suffixes (one for each team)
            if len(suffixes) == 2:
                suffix_list = sorted(suffixes)  # Sort for consistency
                
                # Validate both suffixes are in team_codes
                if not all(s in team_codes for s in suffix_list):
                    logger.warning(
                        f"Market suffixes {suffix_list} not found in team_codes '{team_codes}' "
                        f"for {event_ticker}. Falling back to length-based splitting."
                    )
                else:
                    # Try both possible orderings and find the one that works
                    # VERIFIED: Kalshi uses AWAY-HOME order
                    for suffix in suffix_list:
                        if team_codes.startswith(suffix):
                            # This suffix is first (away team)
                            away_code = suffix
                            home_code = team_codes[len(suffix):]
                            
                            # Validate home_code is the other suffix
                            if home_code in suffix_list and home_code != away_code:
                                logger.info(
                                    f"Extracted team codes using market suffixes for {event_ticker}: "
                                    f"away={away_code}, home={home_code}"
                                )
                                return away_code, home_code
                        
                        elif team_codes.endswith(suffix):
                            # This suffix is last (home team)
                            home_code = suffix
                            away_code = team_codes[:-len(suffix)]
                            
                            # Validate away_code is the other suffix
                            if away_code in suffix_list and away_code != home_code:
                                logger.info(
                                    f"Extracted team codes using market suffixes for {event_ticker}: "
                                    f"away={away_code}, home={home_code}"
                                )
                                return away_code, home_code
                    
                    # If we get here, suffixes didn't match expected pattern
                    logger.warning(
                        f"Could not match suffixes {suffix_list} to team_codes '{team_codes}' "
                        f"for {event_ticker}. Falling back to length-based splitting."
                    )
            
            elif len(suffixes) == 1:
                logger.warning(
                    f"Only 1 unique suffix found in market tickers for {event_ticker}: {suffixes}. "
                    f"Expected 2 (one per team). Falling back to length-based splitting."
                )
            
            elif len(suffixes) > 2:
                logger.warning(
                    f"Found {len(suffixes)} unique suffixes for {event_ticker}: {suffixes}. "
                    f"Expected 2 (one per team). Falling back to length-based splitting."
                )
            
            else:  # len(suffixes) == 0
                logger.warning(
                    f"No valid suffixes extracted from market tickers for {event_ticker}. "
                    f"Falling back to length-based splitting."
                )
        
        # Strategy 2: Try standard splits based on length
        # ENHANCED: Use team code database to resolve ambiguous splits
        # VERIFIED patterns from real Kalshi tickers:
        # - NBA: 3+3 (GSWLAL, MIAGSW)
        # - NFL: 2+3 or 2+2 (NEDEN, SFPHI)
        # - MLB: 3+3 or 2+3 (NYYBOS, KCMIN)
        # Remember: Kalshi uses AWAY-HOME order (first team is away, second is home)
        team_codes_len = len(team_codes)
        
        # Import team code database for enhanced resolution
        try:
            from .team_code_database import (
                get_possible_splits,
                resolve_ambiguous_split,
                validate_split_with_database
            )
            use_database = True
        except ImportError:
            logger.warning("Team code database not available, using basic splitting")
            use_database = False
        
        if team_codes_len == 6:
            # Standard case: 3+3 (e.g., GSWLAL = "GSW at LAL")
            # VERIFIED: NBA uses 3-letter codes
            away_code = team_codes[:3]
            home_code = team_codes[3:]
            
            if validate_split_result(event_ticker, team_codes, away_code, home_code, "6-char (3+3)"):
                return away_code, home_code
            else:
                logger.error(f"6-char split validation failed for {event_ticker}")
                return None, None
        
        elif team_codes_len == 4:
            # 2+2 case (e.g., KCDEN = "KC at DEN")
            # VERIFIED: Some NFL teams use 2-letter codes
            away_code = team_codes[:2]
            home_code = team_codes[2:]
            
            if validate_split_result(event_ticker, team_codes, away_code, home_code, "4-char (2+2)"):
                return away_code, home_code
            else:
                logger.error(f"4-char split validation failed for {event_ticker}")
                return None, None
        
        elif team_codes_len == 5:
            # Mixed: 2+3 or 3+2 - AMBIGUOUS without additional information!
            # VERIFIED examples:
            # - NEDEN = "NE at DEN" (2+3) ✅
            # - SFPHI = "SF at PHI" (2+3) ✅
            # - LACNE = "LAC at NE" (3+2) ✅
            
            # STRATEGY 1: Try team code database first (NEW!)
            if use_database:
                # Extract sport from event ticker
                sport = event_ticker.split("-")[0] if "-" in event_ticker else None
                
                if sport:
                    possible_splits = get_possible_splits(5)
                    result = resolve_ambiguous_split(team_codes, sport, possible_splits)
                    
                    if result:
                        away_code, home_code = result
                        logger.info(
                            f"Resolved 5-char split using team code database for {event_ticker}: "
                            f"away={away_code}, home={home_code}"
                        )
                        
                        # Validate the split
                        is_valid, error_msg = validate_split_with_database(away_code, home_code, sport)
                        if is_valid:
                            return away_code, home_code
                        else:
                            logger.warning(
                                f"Database split validation failed: {error_msg}"
                            )
            
            # STRATEGY 2: Use market ticker suffixes if provided
            if market_tickers:
                # Extract all suffixes from market tickers
                suffixes = []
                for ticker in market_tickers:
                    suffix = extract_ticker_suffix(ticker)
                    if suffix:
                        suffixes.append(suffix)
                
                # Validate we have exactly 2 unique suffixes
                unique_suffixes = list(set(suffixes))
                if len(unique_suffixes) != 2:
                    logger.error(
                        f"Expected 2 unique team suffixes for {event_ticker}, "
                        f"got {len(unique_suffixes)}: {unique_suffixes}. "
                        f"REJECTING ambiguous 5-char split."
                    )
                    return None, None
                
                # Try both possible splits and validate against suffixes
                possible_splits = [
                    (team_codes[:2], team_codes[2:]),  # 2+3 split
                    (team_codes[:3], team_codes[3:])   # 3+2 split
                ]
                
                valid_splits = []
                for away, home in possible_splits:
                    # Check if both codes are in our suffix list
                    if away in unique_suffixes and home in unique_suffixes:
                        valid_splits.append((away, home))
                        logger.debug(
                            f"Valid 5-char split found: away={away}, home={home}"
                        )
                
                # We should have exactly ONE valid split
                if len(valid_splits) == 1:
                    away_code, home_code = valid_splits[0]
                    logger.info(
                        f"Resolved ambiguous 5-char split for {event_ticker}: "
                        f"away={away_code}, home={home_code} "
                        f"(validated against market suffixes)"
                    )
                    return away_code, home_code
                
                elif len(valid_splits) == 0:
                    logger.error(
                        f"No valid 5-char split found for {event_ticker}. "
                        f"Team codes '{team_codes}' do not match suffixes {unique_suffixes}. "
                        f"REJECTING."
                    )
                    return None, None
                
                else:  # len(valid_splits) > 1
                    logger.error(
                        f"Multiple valid 5-char splits found for {event_ticker}: {valid_splits}. "
                        f"This should not happen! REJECTING to prevent ambiguity."
                    )
                    return None, None
            
            # STRATEGY 3: Reject if no resolution method available
            # CRITICAL FIX: Reject ambiguous 5-char codes without resolution
            # This prevents wrong team code extraction (e.g., "DENLA" as "DE"+"NLA" instead of "DEN"+"LA")
            logger.error(
                f"AMBIGUOUS 5-char team code '{team_codes}' in {event_ticker}. "
                f"Cannot determine if split is 2+3 or 3+2 without market tickers or database match. "
                f"REJECTING to prevent wrong team matching. "
                f"Provide market_tickers parameter to resolve ambiguity."
            )
            return None, None
        
        elif team_codes_len == 7:
            # Could be 3+4 or 4+3 - AMBIGUOUS without market tickers!
            # Examples: GSWLAKERS could be "GSW at LAKERS" (3+4) or "GSWL at AKERS" (4+3)
            
            # CRITICAL: Must use market ticker suffixes to determine split
            if market_tickers:
                # Extract all suffixes from market tickers
                suffixes = []
                for ticker in market_tickers:
                    suffix = extract_ticker_suffix(ticker)
                    if suffix:
                        suffixes.append(suffix)
                
                # Validate we have exactly 2 unique suffixes
                unique_suffixes = list(set(suffixes))
                if len(unique_suffixes) != 2:
                    logger.error(
                        f"Expected 2 unique team suffixes for {event_ticker}, "
                        f"got {len(unique_suffixes)}: {unique_suffixes}. "
                        f"REJECTING ambiguous 7-char split."
                    )
                    return None, None
                
                # Try both possible splits and validate against suffixes
                possible_splits = [
                    (team_codes[:3], team_codes[3:]),  # 3+4 split
                    (team_codes[:4], team_codes[4:])   # 4+3 split
                ]
                
                valid_splits = []
                for away, home in possible_splits:
                    # Check if both codes are in our suffix list
                    if away in unique_suffixes and home in unique_suffixes:
                        valid_splits.append((away, home))
                        logger.debug(
                            f"Valid 7-char split found: away={away}, home={home}"
                        )
                
                # We should have exactly ONE valid split
                if len(valid_splits) == 1:
                    away_code, home_code = valid_splits[0]
                    logger.info(
                        f"Resolved ambiguous 7-char split for {event_ticker}: "
                        f"away={away_code}, home={home_code} "
                        f"(validated against market suffixes)"
                    )
                    return away_code, home_code
                
                elif len(valid_splits) == 0:
                    logger.error(
                        f"No valid 7-char split found for {event_ticker}. "
                        f"Team codes '{team_codes}' do not match suffixes {unique_suffixes}. "
                        f"REJECTING."
                    )
                    return None, None
                
                else:  # len(valid_splits) > 1
                    logger.error(
                        f"Multiple valid 7-char splits found for {event_ticker}: {valid_splits}. "
                        f"This should not happen! REJECTING to prevent ambiguity."
                    )
                    return None, None
            
            # CRITICAL FIX: Reject ambiguous 7-char codes without market tickers
            logger.error(
                f"AMBIGUOUS 7-char team code '{team_codes}' in {event_ticker}. "
                f"Cannot determine split without market tickers. "
                f"REJECTING to prevent wrong team matching. "
                f"Provide market_tickers parameter to resolve ambiguity."
            )
            return None, None
        
        else:
            # Unusual format
            logger.warning(
                f"Unusual team code format in {event_ticker}: "
                f"length={team_codes_len}, codes='{team_codes}'"
            )
            return None, None
        
    except Exception as e:
        logger.error(f"Error extracting team codes from {event_ticker}: {e}")
        return None, None


def extract_team_codes_from_event_ticker_validated(
    event_ticker: str,
    market_tickers: Optional[List[str]] = None,
    sport: Optional[str] = None
) -> Tuple[Optional[str], Optional[str]]:
    """
    Extract and validate team codes from Kalshi event ticker.
    
    This is a wrapper around extract_team_codes_from_event_ticker that adds
    validation and fuzzy matching suggestions for invalid codes.
    
    Args:
        event_ticker: Event ticker (e.g., "KXNBA-26MAY11GSWLAL")
        market_tickers: Optional list of market tickers
        sport: Optional sport series ticker (e.g., "KXNBA") for validation
               If not provided, will be extracted from event_ticker
        
    Returns:
        Tuple of (away_code, home_code) or (None, None) if extraction/validation fails
        
    Examples:
        >>> # Valid extraction
        >>> extract_team_codes_from_event_ticker_validated("KXNBA-26FEB07GSWLAL")
        ("GSW", "LAL")  # ✅ Valid NBA teams
        
        >>> # Invalid team codes with suggestions
        >>> extract_team_codes_from_event_ticker_validated("KXNBA-26FEB07GSWXYZ")
        (None, None)  # ❌ XYZ is not valid, suggestions logged
    """
    from .team_aliases import (
        validate_team_code_pair,
        suggest_similar_team_code,
        is_valid_team_code
    )
    
    # Extract sport from event ticker if not provided
    if not sport:
        parts = event_ticker.split("-")
        if len(parts) >= 1:
            # Extract sport prefix (e.g., "KXNBA" from "KXNBA-26MAY11GSWLAL")
            sport = parts[0]
    
    # Extract team codes using standard method
    result = extract_team_codes_from_event_ticker(
        event_ticker, market_tickers
    )
    
    # Unpack the ExtractionResult
    away_code = result.away_code
    home_code = result.home_code
    
    if not away_code or not home_code:
        return None, None
    
    # Validate the extracted codes
    is_valid, error_msg = validate_team_code_pair(away_code, home_code, sport)
    
    if not is_valid:
        logger.warning(
            f"Team code validation failed for {event_ticker}: {error_msg}"
        )
        
        # Try to suggest corrections using fuzzy matching
        if "Invalid away team code" in error_msg:
            suggestions = suggest_similar_team_code(away_code, sport)
            if suggestions:
                logger.info(
                    f"Did you mean one of these for away team '{away_code}'? "
                    f"{', '.join(f'{code} (similarity: {score:.2f})' for code, score in suggestions)}"
                )
        elif "Invalid home team code" in error_msg:
            suggestions = suggest_similar_team_code(home_code, sport)
            if suggestions:
                logger.info(
                    f"Did you mean one of these for home team '{home_code}'? "
                    f"{', '.join(f'{code} (similarity: {score:.2f})' for code, score in suggestions)}"
                )
        
        return None, None
    
    logger.debug(
        f"Validated team codes for {event_ticker}: "
        f"away={away_code}, home={home_code}"
    )
    
    return away_code, home_code


def extract_ticker_suffix(ticker: str) -> Optional[str]:
    """
    Extract team code suffix from market ticker.
    
    Ticker format: KXNBA-26MAY11GSWMEM-GSW
    Suffix is the part after the last hyphen.
    
    ENHANCED: Now validates suffix format and length
    UPDATED: Recognizes "TIE" as valid suffix for 3-way markets (soccer)
    
    Args:
        ticker: Market ticker
        
    Returns:
        Team code suffix or None if parsing fails
        
    Examples:
        >>> extract_ticker_suffix("KXNBA-26MAY11GSWMEM-GSW")
        "GSW"
        
        >>> extract_ticker_suffix("KXNFL-26DEC25KCDEN-KC")
        "KC"
        
        >>> extract_ticker_suffix("KXEPLGAME-26MAY13ARSCHE-TIE")
        "TIE"
        
        >>> extract_ticker_suffix("INVALID")
        None  # Not enough parts
    """
    try:
        parts = ticker.split("-")
        if len(parts) < 3:
            logger.debug(f"Invalid ticker format (expected 3+ parts): {ticker}")
            return None
        
        suffix = parts[-1]
        
        # Validate suffix format
        # Team codes should be 2-4 alphanumeric characters
        # Special case: "TIE" for 3-way markets (soccer)
        if not suffix:
            logger.debug(f"Empty suffix in ticker: {ticker}")
            return None
        
        # Allow "TIE" as special suffix for 3-way markets
        # Kalshi uses "TIE" not "DRAW" (verified from live markets)
        if suffix == "TIE":
            return suffix
        
        if not suffix.isalnum():
            logger.debug(f"Non-alphanumeric suffix '{suffix}' in ticker: {ticker}")
            return None
        
        if not (2 <= len(suffix) <= 4):
            logger.debug(
                f"Unusual suffix length ({len(suffix)}) for '{suffix}' in ticker: {ticker}"
            )
            # Don't reject, but log for monitoring
        
        return suffix
        
    except Exception as e:
        logger.error(f"Error extracting suffix from {ticker}: {e}")
        return None


def build_composite_key(
    series_ticker: str,
    away_code: str,
    home_code: str,
    game_date_et: str,
    game_number: int = 1
) -> Tuple[str, str, str, str, int]:
    """
    Build composite key for market index lookup.
    
    **IMPORTANT: Uses AWAY-HOME order to match Kalshi's ticker convention**
    **ENHANCED: Now includes game_number for doubleheader support**
    
    Args:
        series_ticker: Series ticker (e.g., "KXNBA")
        away_code: Away team code (e.g., "GSW")
        home_code: Home team code (e.g., "LAL")
        game_date_et: Game date in ET (YYYY-MM-DD)
        game_number: Game number for doubleheaders (1 for first game, 2 for second, default=1)
        
    Returns:
        Tuple of (series, away, home, date, game_number) for use as dict key
        
    Examples:
        >>> # Single game (default game_number=1)
        >>> build_composite_key("KXNBA", "GSW", "LAL", "2026-02-07")
        ("KXNBA", "GSW", "LAL", "2026-02-07", 1)
        
        >>> # Doubleheader - Game 1
        >>> build_composite_key("KXMLB", "NYY", "BOS", "2026-07-04", game_number=1)
        ("KXMLB", "NYY", "BOS", "2026-07-04", 1)
        
        >>> # Doubleheader - Game 2
        >>> build_composite_key("KXMLB", "NYY", "BOS", "2026-07-04", game_number=2)
        ("KXMLB", "NYY", "BOS", "2026-07-04", 2)
    """
    return (series_ticker, away_code, home_code, game_date_et, game_number)


def validate_team_codes(home_code: str, away_code: str) -> bool:
    """
    Validate that team codes are reasonable.
    
    Args:
        home_code: Home team code
        away_code: Away team code
        
    Returns:
        True if codes appear valid, False otherwise
        
    Validation rules:
        - Both codes must be non-empty
        - Both codes must be 2-4 characters
        - Codes must be different
        - Codes must be alphanumeric
    """
    if not home_code or not away_code:
        return False
    
    if len(home_code) < 2 or len(home_code) > 4:
        return False
    
    if len(away_code) < 2 or len(away_code) > 4:
        return False
    
    if home_code == away_code:
        return False
    
    if not home_code.isalnum() or not away_code.isalnum():
        return False
    
    return True


def validate_split_result(
    event_ticker: str,
    team_codes: str,
    away_code: Optional[str],
    home_code: Optional[str],
    split_method: str
) -> bool:
    """
    Validate the result of a team code split operation.
    
    This function performs comprehensive validation to ensure the split
    was successful and the resulting codes are legitimate.
    
    Args:
        event_ticker: Original event ticker
        team_codes: Concatenated team codes string
        away_code: Extracted away team code
        home_code: Extracted home team code
        split_method: Method used for splitting (for logging)
        
    Returns:
        True if split is valid, False otherwise
        
    Validation checks:
        1. Both codes are non-None
        2. Codes concatenate back to original team_codes
        3. Codes pass basic validation (length, format)
        4. Codes are different from each other
        
    Examples:
        >>> validate_split_result("KXNBA-26MAY11GSWLAL", "GSWLAL", "GSW", "LAL", "6-char")
        True  # ✅ Valid split
        
        >>> validate_split_result("KXNBA-26MAY11GSWLAL", "GSWLAL", "GS", "WLAL", "ambiguous")
        False  # ❌ Codes don't concatenate correctly
    """
    # Check 1: Both codes must exist
    if not away_code or not home_code:
        logger.error(
            f"Split validation failed for {event_ticker}: "
            f"One or both codes are None (away={away_code}, home={home_code})"
        )
        return False
    
    # Check 2: Codes must concatenate back to original
    if away_code + home_code != team_codes:
        logger.error(
            f"Split validation failed for {event_ticker}: "
            f"Codes don't concatenate correctly. "
            f"Expected '{team_codes}', got '{away_code}{home_code}' "
            f"(away={away_code}, home={home_code})"
        )
        return False
    
    # Check 3: Basic validation
    if not validate_team_codes(home_code, away_code):
        logger.error(
            f"Split validation failed for {event_ticker}: "
            f"Codes failed basic validation (away={away_code}, home={home_code})"
        )
        return False
    
    # Check 4: Codes must be different
    if away_code == home_code:
        logger.error(
            f"Split validation failed for {event_ticker}: "
            f"Away and home codes are identical: {away_code}"
        )
        return False
    
    logger.debug(
        f"Split validation passed for {event_ticker}: "
        f"away={away_code}, home={home_code}, method={split_method}"
    )
    
    return True


_KALSHI_MONTHS = {
    "JAN": 1,
    "FEB": 2,
    "MAR": 3,
    "APR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AUG": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DEC": 12,
}


def parse_game_date_from_event_ticker(event_ticker: str) -> Optional[str]:
    """
    Parse the Kalshi event ticker date token into an ET game date (YYYY-MM-DD).

    Kalshi encodes the scheduled game date in the event ticker using YYMMMDD,
    optionally followed by a HHMM start time for doubleheaders.

    Examples:
        KXNBA-26MAY11GSWLAL -> 2026-05-11
        KXMLB-26JUL041840NYYBOS -> 2026-07-04
    """
    parts = (event_ticker or "").split("-")
    if len(parts) < 2:
        return None

    date_segment = parts[1]
    if len(date_segment) < 7:
        return None

    date_token = date_segment[:7]
    year_suffix = date_token[:2]
    month_token = date_token[2:5].upper()
    day_token = date_token[5:7]

    if not year_suffix.isdigit() or not day_token.isdigit():
        return None

    month = _KALSHI_MONTHS.get(month_token)
    if month is None:
        return None

    try:
        parsed = datetime(2000 + int(year_suffix), month, int(day_token))
    except ValueError:
        return None

    return parsed.strftime("%Y-%m-%d")


def parse_event_start_time_et(event_ticker: str) -> Optional[datetime]:
    """
    Parse an optional HHMM start time encoded in a Kalshi event ticker.

    Returns an timezone-aware Eastern Time datetime on the ticker's game date,
    or None when the ticker does not include a start-time component.
    """
    parts = (event_ticker or "").split("-")
    if len(parts) < 2:
        return None

    date_segment = parts[1]
    if len(date_segment) < 11 or not date_segment[7:11].isdigit():
        return None

    game_date = parse_game_date_from_event_ticker(event_ticker)
    if not game_date:
        return None

    year, month, day = (int(part) for part in game_date.split("-"))
    hour = int(date_segment[7:9])
    minute = int(date_segment[9:11])

    try:
        return datetime(year, month, day, hour, minute, tzinfo=ET)
    except ValueError:
        return None


def team_codes_segment_after_date(date_and_teams: str) -> str:
    """
    Return the team-code portion of an event ticker segment after the date token.

    Kalshi event segments use YYMMMDD, optionally followed by a 4-digit HHMM
    start time for doubleheaders, then concatenated team codes.
    """
    if len(date_and_teams) <= 7:
        return ""

    remainder = date_and_teams[7:]
    if len(remainder) >= 4 and remainder[:4].isdigit():
        return remainder[4:]
    return remainder


def parse_event_ticker(
    event_ticker: str,
    market_tickers: Optional[List[str]] = None
) -> Optional[Tuple[str, str]]:
    """
    Parse event ticker and return team codes if valid.
    
    This is a convenience wrapper that combines extraction and validation.
    
    **IMPORTANT: Returns (away_code, home_code) to match Kalshi's AWAY-HOME order**
    
    Args:
        event_ticker: Event ticker to parse
        market_tickers: Optional market tickers to help with parsing
        
    Returns:
        Tuple of (away_code, home_code) if valid, None otherwise
        
    Example:
        >>> parse_event_ticker("KXNBA-26FEB07GSWLAL")
        ("GSW", "LAL")  # GSW away, LAL home
    """
    result = extract_team_codes_from_event_ticker(
        event_ticker, market_tickers
    )
    
    away_code = result.away_code
    home_code = result.home_code
    
    if away_code and home_code and validate_team_codes(away_code, home_code):
        return away_code, home_code
    
    return None




def detect_doubleheader(event_ticker: str, event_description: str = "") -> int:
    """
    Detect if an event is part of a doubleheader and return game number.
    
    Doubleheader indicators:
    - Ticker contains time component (e.g., "1840" for 6:40 PM)
    - Description contains "Game 1", "Game 2", "DH"
    - Multiple games same day between same teams
    
    **ENHANCED:** Now logs warnings when doubleheader detection is uncertain.
    
    Args:
        event_ticker: Kalshi event ticker
        event_description: Optional event description (title)
        
    Returns:
        Game number (1 for first game, 2 for second game, 1 if not a doubleheader)
        
    Examples:
        >>> detect_doubleheader("KXMLB-26JUL041840NYYBOS", "Game 1 of doubleheader")
        1
        
        >>> detect_doubleheader("KXMLB-26JUL042040NYYBOS", "Game 2 of doubleheader")
        2
        
        >>> detect_doubleheader("KXNBA-26FEB07GSWLAL")
        1  # Not a doubleheader
    """
    game_number = 1  # Default
    detection_method = "default"
    
    # Check description for explicit game number
    description_lower = event_description.lower() if event_description else ""
    
    if "game 2" in description_lower or "g2" in description_lower:
        game_number = 2
        detection_method = "description_game2"
    elif "game 1" in description_lower or "g1" in description_lower:
        game_number = 1
        detection_method = "description_game1"
    elif "doubleheader" in description_lower or "dh" in description_lower:
        # If description mentions doubleheader but no game number, check ticker
        # Look for time component in ticker (indicates specific game time)
        parts = event_ticker.split("-")
        if len(parts) >= 2:
            date_teams = parts[1]
            # Check if there's a 4-digit time after the date
            # Format: DDMMMYYHHMM (e.g., 04JUL261840)
            if len(date_teams) > 11:  # Date is 7 chars, time would be 4 more
                time_component = date_teams[7:11]
                if time_component.isdigit():
                    # Has time component, likely a doubleheader
                    # Earlier time = Game 1, later time = Game 2
                    hour = int(time_component[:2])
                    if hour >= 18:  # 6 PM or later
                        game_number = 2
                        detection_method = "ticker_time_evening"
                    else:
                        game_number = 1
                        detection_method = "ticker_time_afternoon"
                else:
                    # Description says doubleheader but no time in ticker
                    logger.warning(
                        f"Doubleheader mentioned in description but no time component in ticker: "
                        f"{event_ticker}. Defaulting to game_number=1. "
                        f"Description: '{event_description}'"
                    )
                    detection_method = "doubleheader_no_time"
            else:
                # Description says doubleheader but ticker too short for time
                logger.warning(
                    f"Doubleheader mentioned but ticker too short for time component: "
                    f"{event_ticker}. Defaulting to game_number=1. "
                    f"Description: '{event_description}'"
                )
                detection_method = "doubleheader_short_ticker"
    else:
        # No doubleheader indicators in description, check ticker anyway
        parts = event_ticker.split("-")
        if len(parts) >= 2:
            date_teams = parts[1]
            if len(date_teams) > 11:
                time_component = date_teams[7:11]
                if time_component.isdigit():
                    # Has time component but no doubleheader in description
                    # This might be a doubleheader that wasn't labeled
                    hour = int(time_component[:2])
                    if hour >= 18:
                        game_number = 2
                        detection_method = "ticker_time_only_evening"
                        logger.info(
                            f"Time component detected in ticker without doubleheader label: "
                            f"{event_ticker} (hour={hour}). Assigning game_number=2. "
                            f"Description: '{event_description}'"
                        )
                    else:
                        game_number = 1
                        detection_method = "ticker_time_only_afternoon"
                        logger.info(
                            f"Time component detected in ticker without doubleheader label: "
                            f"{event_ticker} (hour={hour}). Assigning game_number=1. "
                            f"Description: '{event_description}'"
                        )
    
    logger.debug(
        f"Doubleheader detection for {event_ticker}: game_number={game_number}, "
        f"method={detection_method}"
    )
    
    return game_number


# ============================================================================
# CACHE MANAGEMENT UTILITIES
# ============================================================================

def get_cache_stats() -> dict:
    """
    Get cache performance statistics.
    
    Returns:
        Dictionary with cache statistics:
        - hits: Number of cache hits
        - misses: Number of cache misses
        - total_calls: Total number of extraction calls
        - hit_rate: Cache hit rate (0.0 to 1.0)
        - size: Current cache size
        - max_size: Maximum cache size
        
    Example:
        >>> stats = get_cache_stats()
        >>> print(f"Cache hit rate: {stats['hit_rate']:.1%}")
        Cache hit rate: 85.3%
    """
    global _cache_stats, _team_code_cache
    
    total = _cache_stats["total_calls"]
    hits = _cache_stats["hits"]
    
    return {
        "hits": hits,
        "misses": _cache_stats["misses"],
        "total_calls": total,
        "hit_rate": hits / total if total > 0 else 0.0,
        "size": len(_team_code_cache_with_confidence),
        "max_size": TEAM_CODE_CACHE_SIZE
    }


def clear_cache() -> None:
    """
    Clear the team code extraction cache.
    
    Useful for:
    - Testing
    - Memory management
    - Forcing re-parsing after data updates
    
    Example:
        >>> clear_cache()
        >>> stats = get_cache_stats()
        >>> assert stats['size'] == 0
    """
    global _team_code_cache_with_confidence, _cache_stats
    
    cache_size = len(_team_code_cache_with_confidence)
    _team_code_cache_with_confidence.clear()
    
    logger.info(f"Cleared team code cache ({cache_size} entries)")


def reset_cache_stats() -> None:
    """
    Reset cache statistics counters.
    
    Useful for:
    - Starting fresh performance measurements
    - Testing
    - Periodic monitoring resets
    
    Example:
        >>> reset_cache_stats()
        >>> stats = get_cache_stats()
        >>> assert stats['hits'] == 0
        >>> assert stats['misses'] == 0
    """
    global _cache_stats
    
    _cache_stats = {
        "hits": 0,
        "misses": 0,
        "total_calls": 0
    }
    
    logger.info("Reset cache statistics")


def log_cache_stats() -> None:
    """
    Log current cache statistics.
    
    Useful for monitoring and debugging.
    
    Example:
        >>> log_cache_stats()
        # Logs: "Cache stats: 850 hits, 150 misses, 1000 total (85.0% hit rate), 450/1000 entries"
    """
    stats = get_cache_stats()
    
    logger.info(
        f"Team code cache stats: "
        f"{stats['hits']} hits, "
        f"{stats['misses']} misses, "
        f"{stats['total_calls']} total "
        f"({stats['hit_rate']:.1%} hit rate), "
        f"{stats['size']}/{stats['max_size']} entries"
    )


def warmup_cache(event_tickers: List[str], market_tickers_map: Optional[dict] = None) -> None:
    """
    Pre-populate cache with event tickers.
    
    Useful for:
    - Warming up cache at bot startup
    - Pre-loading known tickers before trading session
    - Reducing latency for first-time ticker parsing
    
    Args:
        event_tickers: List of event tickers to pre-parse
        market_tickers_map: Optional dict mapping event_ticker -> list of market tickers
        
    Example:
        >>> event_tickers = ["KXNBA-26FEB07GSWLAL", "KXNFL-26JAN25SFPHI"]
        >>> warmup_cache(event_tickers)
        # Cache now contains parsed results for these tickers
    """
    logger.info(f"Warming up cache with {len(event_tickers)} event tickers...")
    
    success_count = 0
    for event_ticker in event_tickers:
        market_tickers = None
        if market_tickers_map and event_ticker in market_tickers_map:
            market_tickers = market_tickers_map[event_ticker]
        
        result = extract_team_codes_from_event_ticker(event_ticker, market_tickers)
        if result.away_code and result.home_code:
            success_count += 1
    
    logger.info(
        f"Cache warmup complete: {success_count}/{len(event_tickers)} tickers parsed successfully"
    )
