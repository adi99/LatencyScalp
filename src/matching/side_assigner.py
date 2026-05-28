"""
Side Assigner - Stage 4 of Market Mapping Pipeline

Assigns YES/NO sides correctly to avoid wrong-direction trades.

CRITICAL: Getting this wrong means buying when you should sell!

REFACTORED: Maps based on team identity, not home/away position.

Process:
1. Extract team codes from both Pinnacle event and Kalshi tickers
2. Match teams by identity (not by home/away position)
3. Assign fair probabilities to correct tickers based on team identity
4. Validate probabilities sum to 1.0

This handles cases where Pinnacle and Kalshi disagree on home/away designation.
"""

from typing import Dict, List, Optional, Tuple
import math
from src.utils.logger import get_logger
from .team_aliases import get_team_code
from .ticker_utils import (
    extract_team_codes_from_event_ticker,
    extract_team_codes_from_event_ticker_validated,
    extract_ticker_suffix,
    validate_team_codes
)

logger = get_logger(__name__)

# Probability validation tolerance
# Accounts for floating point errors from vig removal operations
# 0.1% tolerance is appropriate for multiple float operations
PROBABILITY_TOLERANCE = 1e-3

# Extreme probability threshold
# Probabilities below this or above (1 - this) are considered suspicious
# 0.5% threshold catches likely data errors while allowing legitimate blowouts
EXTREME_PROBABILITY_THRESHOLD = 0.005


class SideAssignment:
    """
    Result of side assignment.
    
    REFACTORED: Uses team identity mapping instead of home/away positions.
    
    Each assignment maps a Pinnacle team (identified by name) to a Kalshi ticker.
    The "home" and "away" labels refer to Pinnacle's designation, not Kalshi's.
    """
    
    def __init__(
        self,
        team_assignments: Dict[str, Dict],
        event_ticker: str,
        is_neutral_site: bool = False
    ):
        """
        Initialize side assignment.
        
        Args:
            team_assignments: Dict mapping team codes to their assignments
                Format: {
                    "TEAM1": {
                        "ticker": "KXNBA-...-TEAM1",
                        "fair_prob": 0.65,
                        "pinnacle_role": "home"  # or "away"
                    },
                    "TEAM2": {
                        "ticker": "KXNBA-...-TEAM2",
                        "fair_prob": 0.35,
                        "pinnacle_role": "away"  # or "home"
                    }
                }
            event_ticker: Kalshi event ticker
            is_neutral_site: Whether this is a neutral site game
        """
        self.team_assignments = team_assignments
        self.event_ticker = event_ticker
        self.is_neutral_site = is_neutral_site
        
        # Extract team codes
        self.team_codes = list(team_assignments.keys())
        
        # Validate we have correct number of outcomes. Neutral-site status is
        # venue metadata; it does not imply a draw/TIE outcome.
        has_tie = "TIE" in self.team_codes
        expected_count = 3 if has_tie else 2
        
        if len(self.team_codes) != expected_count:
            logger.error(f"Expected {expected_count} teams, got {len(self.team_codes)}")
            raise ValueError(f"Invalid team count: {len(self.team_codes)}, expected {expected_count}")
        
        # STRICT VALIDATION: Probabilities must sum to 1.0 within tolerance
        # Do NOT renormalize - this would mask upstream calculation errors
        total_prob = sum(
            assignment["fair_prob"] 
            for assignment in team_assignments.values()
        )
        if not math.isclose(total_prob, 1.0, abs_tol=PROBABILITY_TOLERANCE):
            logger.error(
                f"CRITICAL: Probabilities don't sum to 1.0! "
                f"Sum: {total_prob:.10f}, Expected: 1.0 ±{PROBABILITY_TOLERANCE} ({PROBABILITY_TOLERANCE*100}%). "
                f"This indicates an upstream calculation error in devig or probability assignment. "
                f"Fix the upstream code - do NOT renormalize to mask the error."
            )
            raise ValueError(
                f"Invalid probabilities: sum={total_prob:.10f}, expected 1.0 ±{PROBABILITY_TOLERANCE}"
            )
    
    def get_ticker_for_team(self, team_code: str) -> Optional[str]:
        """Get ticker for a specific team code."""
        assignment = self.team_assignments.get(team_code)
        return assignment["ticker"] if assignment else None
    
    def get_prob_for_team(self, team_code: str) -> Optional[float]:
        """Get fair probability for a specific team code."""
        assignment = self.team_assignments.get(team_code)
        return assignment["fair_prob"] if assignment else None
    
    def get_pinnacle_home_assignment(self) -> Optional[Dict]:
        """Get assignment for Pinnacle's home team."""
        for team_code, assignment in self.team_assignments.items():
            if assignment["pinnacle_role"] == "home":
                return {"team_code": team_code, **assignment}
        return None
    
    def get_pinnacle_away_assignment(self) -> Optional[Dict]:
        """Get assignment for Pinnacle's away team."""
        for team_code, assignment in self.team_assignments.items():
            if assignment["pinnacle_role"] == "away":
                return {"team_code": team_code, **assignment}
        return None
    
    def __repr__(self):
        assignments_str = ", ".join(
            f"{code}@{data['fair_prob']:.4f}" 
            for code, data in self.team_assignments.items()
        )
        return f"SideAssignment({assignments_str})"
    
    def to_dict(self) -> Dict:
        """Convert to dictionary for easy serialization."""
        return {
            "team_assignments": self.team_assignments,
            "event_ticker": self.event_ticker,
            "team_codes": self.team_codes
        }


class SideAssigner:
    """
    Assign YES/NO sides to Kalshi tickers.
    
    This is the most dangerous step in the pipeline - getting it wrong
    means trading the wrong direction!
    """
    
    def __init__(self):
        """Initialize the side assigner."""
        self.stats = {
            "total_assignments": 0,
            "successful": 0,
            "failed_suffix_extraction": 0,
            "failed_kalshi_extraction": 0,  # Kalshi team code extraction failed
            "failed_validation": 0,
            "failed_probability_validation": 0,  # Invalid probabilities
            "team_code_mismatch": 0,  # Pinnacle vs Kalshi team code mismatch
            "missing_team_aliases": 0,  # Team names not in aliases
            "duplicate_ticker_suffix": 0  # Duplicate suffix in ticker map
        }
    
    def assign(
        self,
        match_result,
        normalized_event: Dict
    ) -> Optional[SideAssignment]:
        """
        Assign sides for a matched event.
        
        REFACTORED: Maps based on team identity, not home/away position.
        UPDATED: Supports 3-way markets (soccer) with draw outcome.
        
        Strategy:
        1. Get team codes for both Pinnacle teams
        2. Extract team codes from Kalshi event ticker
        3. Match Pinnacle teams to Kalshi tickers by team code identity
        4. Assign probabilities based on team identity match
        5. For 3-way markets: also handle draw outcome
        
        Args:
            match_result: MatchResult from Stage 3
            normalized_event: Normalized event from Stage 2
            
        Returns:
            SideAssignment or None if assignment fails
        """
        self.stats["total_assignments"] += 1
        
        try:
            # Check if this is a 3-way market
            is_three_way = normalized_event.get("is_three_way_market", False)
            
            # STEP 1: Validate probabilities FIRST (fail fast before any expensive operations)
            pinnacle_home_prob = normalized_event["fair_home_prob"]
            pinnacle_away_prob = normalized_event["fair_away_prob"]
            
            if is_three_way:
                pinnacle_draw_prob = normalized_event["fair_draw_prob"]
                if not self._validate_probabilities_three_way(pinnacle_home_prob, pinnacle_draw_prob, pinnacle_away_prob):
                    self.stats["failed_probability_validation"] += 1
                    return None
            else:
                if not self._validate_probabilities(pinnacle_home_prob, pinnacle_away_prob):
                    self.stats["failed_probability_validation"] += 1
                    return None
            
            # STEP 2: Extract Pinnacle team information
            sport = normalized_event["sport"]
            pinnacle_home_name = normalized_event["home_name_cleaned"]
            pinnacle_away_name = normalized_event["away_name_cleaned"]

            match_metadata = getattr(match_result, "metadata", {}) or {}
            if match_metadata.get("match_type") == "participant_title":
                return self._assign_individual_sport(
                    match_result=match_result,
                    normalized_event=normalized_event,
                    pinnacle_home_prob=pinnacle_home_prob,
                    pinnacle_away_prob=pinnacle_away_prob,
                )
            
            # STEP 3: Get team codes for Pinnacle teams (must exist in aliases)
            pinnacle_home_code = get_team_code(pinnacle_home_name, sport)
            pinnacle_away_code = get_team_code(pinnacle_away_name, sport)
            
            # CRITICAL: If we couldn't get Pinnacle codes from aliases, REJECT the match
            # This prevents wrong-direction trades when Pinnacle and Kalshi disagree on home/away
            # Check for None explicitly (empty strings would be caught by validation later)
            if pinnacle_home_code is None or pinnacle_away_code is None:
                self.stats["missing_team_aliases"] += 1
                
                missing_teams = []
                if pinnacle_home_code is None:
                    missing_teams.append(f"home='{pinnacle_home_name}'")
                if pinnacle_away_code is None:
                    missing_teams.append(f"away='{pinnacle_away_name}'")
                
                # Log detailed information for manual review
                logger.error(
                    f"REJECTED: Team codes not in aliases for {', '.join(missing_teams)}. "
                    f"Cannot safely determine home/away mapping. "
                    f"Kalshi ticker: {match_result.event_ticker}. "
                    f"Add team names to TEAM_ALIASES to enable matching."
                )
                
                # Log to unmapped events for manual review
                logger.info(
                    f"Unmapped team names - Sport: {sport}, "
                    f"Home: '{pinnacle_home_name}', Away: '{pinnacle_away_name}'. "
                    f"Add to team_aliases.py to enable matching."
                )
                
                return None
            
            # Additional validation: Reject empty string team codes
            # Empty strings indicate a data quality issue
            if not pinnacle_home_code or not pinnacle_away_code:
                self.stats["failed_validation"] += 1
                logger.error(
                    f"REJECTED: Empty team code detected! "
                    f"Home: '{pinnacle_home_code}', Away: '{pinnacle_away_code}'. "
                    f"This indicates a data quality issue in team aliases."
                )
                return None
            
            # STEP 4: Extract and validate team codes from Kalshi event ticker
            # Returns (away_code, home_code) tuple after validation
            # This wrapper function handles ExtractionResult unpacking internally
            kalshi_first_code, kalshi_second_code = extract_team_codes_from_event_ticker_validated(
                match_result.event_ticker,
                market_tickers=match_result.tickers,
                sport=sport
            )
            
            # STEP 5: CRITICAL VALIDATION - Verify Pinnacle and Kalshi team codes match
            # This single check validates:
            # 1. Both Kalshi codes were extracted successfully (not None)
            # 2. Team codes match between Pinnacle and Kalshi
            # 3. We're matching the same game
            # This prevents wrong-direction trades from mismatched games or extraction failures
            kalshi_team_codes = {kalshi_first_code, kalshi_second_code}
            pinnacle_team_codes = {pinnacle_home_code, pinnacle_away_code}
            
            if kalshi_team_codes != pinnacle_team_codes:
                # Determine specific failure reason for better error tracking
                if None in kalshi_team_codes:
                    self.stats["failed_kalshi_extraction"] += 1
                    logger.error(
                        f"REJECTED: Failed to extract team codes from Kalshi ticker. "
                        f"Ticker: {match_result.event_ticker}, "
                        f"Extracted: away={kalshi_first_code}, home={kalshi_second_code}. "
                        f"This indicates a ticker format error or unsupported market type."
                    )
                else:
                    self.stats["team_code_mismatch"] += 1
                    logger.error(
                        f"CRITICAL: Team code mismatch between Pinnacle and Kalshi! "
                        f"Pinnacle: {pinnacle_team_codes} ({pinnacle_away_code} away, {pinnacle_home_code} home), "
                        f"Kalshi: {kalshi_team_codes} ({kalshi_first_code} away, {kalshi_second_code} home). "
                        f"Event: {pinnacle_home_name} vs {pinnacle_away_name}. "
                        f"Ticker: {match_result.event_ticker}. "
                        f"This indicates a matching error or home/away disagreement. REJECTING to prevent wrong-direction trade."
                    )
                return None
            
            logger.debug(
                f"Team code validation passed: Pinnacle {pinnacle_team_codes} matches Kalshi {kalshi_team_codes}"
            )
            
            # Build team code to ticker mapping with validation
            # CRITICAL: This mapping determines which ticker gets which probability
            # Getting this wrong means trading the wrong direction!
            ticker_map = self._build_ticker_map(match_result.tickers, is_three_way)
            if ticker_map is None:
                # Error already logged in _build_ticker_map with specific counter
                return None
            
            # CRITICAL VALIDATION: Verify we have correct number of tickers
            expected_ticker_count = 3 if is_three_way else 2
            if len(ticker_map) != expected_ticker_count:
                self.stats["failed_validation"] += 1
                logger.error(
                    f"CRITICAL: Expected exactly {expected_ticker_count} tickers, got {len(ticker_map)}. "
                    f"Available suffixes: {list(ticker_map.keys())}. "
                    f"Total tickers: {len(match_result.tickers)}. "
                    f"Market type: {'3-way' if is_three_way else '2-way'}. "
                    f"This indicates malformed market data. REJECTING to prevent wrong-direction trade."
                )
                return None
            
            # CRITICAL VALIDATION: Verify we have tickers for both Pinnacle teams
            if pinnacle_home_code not in ticker_map or pinnacle_away_code not in ticker_map:
                self.stats["failed_validation"] += 1
                missing = []
                if pinnacle_home_code not in ticker_map:
                    missing.append(f"home={pinnacle_home_code}")
                if pinnacle_away_code not in ticker_map:
                    missing.append(f"away={pinnacle_away_code}")
                
                logger.error(
                    f"CRITICAL: Missing tickers for teams: {', '.join(missing)}. "
                    f"Available suffixes: {list(ticker_map.keys())}. "
                    f"Pinnacle teams: home={pinnacle_home_code}, away={pinnacle_away_code}. "
                    f"This indicates a team code mismatch or missing market data. "
                    f"REJECTING to prevent wrong-direction trade."
                )
                return None
            
            # For 3-way markets, also verify TIE ticker exists
            if is_three_way and "TIE" not in ticker_map:
                self.stats["failed_validation"] += 1
                logger.error(
                    f"CRITICAL: 3-way market missing TIE ticker! "
                    f"Available suffixes: {list(ticker_map.keys())}. "
                    f"This indicates malformed 3-way market data. "
                    f"REJECTING to prevent wrong-direction trade."
                )
                return None
            
            # Build team assignments based on identity
            # Keys are guaranteed to exist due to validation above
            home_ticker = ticker_map[pinnacle_home_code]
            away_ticker = ticker_map[pinnacle_away_code]
            
            # Validate tickers are different (sanity check)
            if home_ticker == away_ticker:
                self.stats["failed_validation"] += 1
                logger.error(
                    f"CRITICAL: Home and away tickers are identical! "
                    f"Ticker: {home_ticker}. This indicates malformed market data. "
                    f"REJECTING to prevent wrong-direction trade."
                )
                return None
            
            # Build team assignments
            team_assignments = {
                pinnacle_home_code: {
                    "ticker": home_ticker,
                    "fair_prob": pinnacle_home_prob,
                    "pinnacle_role": "home"
                },
                pinnacle_away_code: {
                    "ticker": away_ticker,
                    "fair_prob": pinnacle_away_prob,
                    "pinnacle_role": "away"
                }
            }
            
            # Add tie for 3-way markets
            if is_three_way:
                tie_ticker = ticker_map["TIE"]
                
                # Validate tie ticker is different from team tickers
                if tie_ticker == home_ticker or tie_ticker == away_ticker:
                    self.stats["failed_validation"] += 1
                    logger.error(
                        f"CRITICAL: Tie ticker conflicts with team ticker! "
                        f"Tie: {tie_ticker}, Home: {home_ticker}, Away: {away_ticker}. "
                        f"This indicates malformed market data. "
                        f"REJECTING to prevent wrong-direction trade."
                    )
                    return None
                
                team_assignments["TIE"] = {
                    "ticker": tie_ticker,
                    "fair_prob": pinnacle_draw_prob,
                    "pinnacle_role": "draw"
                }
            
            # FINAL VALIDATION: Verify ticker suffixes match team codes
            # This cross-check ensures the mapping is correct
            # Validation already performed during ticker_map construction
            # No need to re-extract suffixes here
            
            # Detect neutral site games
            is_neutral = is_neutral_site_event(normalized_event)
            if is_neutral:
                logger.info(
                    f"Detected neutral site game: {pinnacle_home_name} vs {pinnacle_away_name}. "
                    f"Home/away designations are arbitrary for this event."
                )
            
            # Create side assignment
            assignment = SideAssignment(
                team_assignments=team_assignments,
                event_ticker=match_result.event_ticker,
                is_neutral_site=is_neutral
            )
            
            self.stats["successful"] += 1
            
            if is_three_way:
                logger.debug(
                    f"Assigned sides (3-way): {pinnacle_home_code} (home) @ {pinnacle_home_prob:.4f}, "
                    f"TIE @ {pinnacle_draw_prob:.4f}, "
                    f"{pinnacle_away_code} (away) @ {pinnacle_away_prob:.4f}"
                    f"{' [NEUTRAL SITE]' if is_neutral else ''}"
                )
            else:
                logger.debug(
                    f"Assigned sides: {pinnacle_home_code} (home) @ {pinnacle_home_prob:.4f}, "
                    f"{pinnacle_away_code} (away) @ {pinnacle_away_prob:.4f}"
                    f"{' [NEUTRAL SITE]' if is_neutral else ''}"
                )
            
            return assignment
            
        except ValueError as e:
            # Probability validation errors
            logger.error(f"Probability validation error: {e}")
            self.stats["failed_probability_validation"] += 1
            return None
        except Exception as e:
            logger.error(f"Unexpected error assigning sides: {e}", exc_info=True)
            self.stats["failed_validation"] += 1
            return None
    
    def _assign_individual_sport(
        self,
        match_result,
        normalized_event: Dict,
        pinnacle_home_prob: float,
        pinnacle_away_prob: float
    ) -> Optional[SideAssignment]:
        """
        Assign sides for individual-player sports after matcher resolved players.

        The matcher must provide explicit ticker assignments. Without that
        metadata we intentionally fall back to the normal team-code path.
        """
        metadata = getattr(match_result, "metadata", {}) or {}
        if metadata.get("match_type") != "participant_title":
            return None

        participant_assignments = (
            metadata.get("participant_assignments")
            or metadata.get("player_assignments")
            or {}
        )
        home_assignment = participant_assignments.get("home") or {}
        away_assignment = participant_assignments.get("away") or {}

        home_code = home_assignment.get("code")
        away_code = away_assignment.get("code")
        home_ticker = home_assignment.get("ticker")
        away_ticker = away_assignment.get("ticker")
        is_three_way = normalized_event.get("is_three_way_market", False)

        if not home_code or not away_code or not home_ticker or not away_ticker:
            self.stats["failed_validation"] += 1
            logger.error(
                f"REJECTED: Participant-title match result missing assignment metadata. "
                f"Event: {match_result.event_ticker}, metadata={metadata}"
            )
            return None

        if home_code == away_code or home_ticker == away_ticker:
            self.stats["failed_validation"] += 1
            logger.error(
                f"REJECTED: Participant-title assignments are not distinct. "
                f"Event: {match_result.event_ticker}, "
                f"home={home_code}/{home_ticker}, away={away_code}/{away_ticker}"
            )
            return None

        known_tickers = set(match_result.tickers or [])
        if known_tickers and (home_ticker not in known_tickers or away_ticker not in known_tickers):
            self.stats["failed_validation"] += 1
            logger.error(
                f"REJECTED: Participant-title assignment tickers are not in matched tickers. "
                f"Event: {match_result.event_ticker}, "
                f"matched={match_result.tickers}, home={home_ticker}, away={away_ticker}"
            )
            return None

        team_assignments = {
            home_code: {
                "ticker": home_ticker,
                "fair_prob": pinnacle_home_prob,
                "pinnacle_role": "home"
            },
            away_code: {
                "ticker": away_ticker,
                "fair_prob": pinnacle_away_prob,
                "pinnacle_role": "away"
            }
        }

        if is_three_way:
            draw_assignment = participant_assignments.get("draw") or {}
            draw_ticker = draw_assignment.get("ticker")

            if not draw_ticker:
                self.stats["failed_validation"] += 1
                logger.error(
                    f"REJECTED: Participant-title 3-way match missing draw ticker. "
                    f"Event: {match_result.event_ticker}, metadata={metadata}"
                )
                return None

            if draw_ticker in {home_ticker, away_ticker}:
                self.stats["failed_validation"] += 1
                logger.error(
                    f"REJECTED: Participant-title draw ticker conflicts with side ticker. "
                    f"Event: {match_result.event_ticker}, draw={draw_ticker}"
                )
                return None

            if "fair_draw_prob" not in normalized_event:
                self.stats["failed_probability_validation"] += 1
                logger.error(
                    f"REJECTED: Participant-title 3-way event missing fair_draw_prob. "
                    f"Event: {match_result.event_ticker}"
                )
                return None

            team_assignments["TIE"] = {
                "ticker": draw_ticker,
                "fair_prob": normalized_event["fair_draw_prob"],
                "pinnacle_role": "draw"
            }

        assignment = SideAssignment(
            team_assignments=team_assignments,
            event_ticker=match_result.event_ticker,
            is_neutral_site=False,
        )

        self.stats["successful"] += 1
        logger.debug(
            f"Assigned participant-title sides: {home_code} (home) @ {pinnacle_home_prob:.4f}, "
            f"{away_code} (away) @ {pinnacle_away_prob:.4f}"
        )

        return assignment

    def _build_ticker_map(self, tickers: List[str], is_three_way: bool = False) -> Optional[Dict[str, str]]:
        """
        Build mapping from team codes to tickers.
        
        Performs all suffix extraction and validation in one pass.
        
        Args:
            tickers: List of market tickers
            is_three_way: Whether this is a 3-way market (expects 3 tickers including TIE)
            
        Returns:
            Dict mapping team code to ticker, or None if validation fails
        """
        ticker_map = {}
        
        for ticker in tickers:
            suffix = extract_ticker_suffix(ticker)
            
            # Validate suffix extraction succeeded
            if suffix is None:
                self.stats["failed_suffix_extraction"] += 1
                logger.error(
                    f"CRITICAL: Failed to extract suffix from ticker! "
                    f"Ticker: {ticker}. This indicates a ticker format error. "
                    f"REJECTING to prevent wrong-direction trade."
                )
                return None
            
            # Check for duplicate suffixes (should never happen)
            if suffix in ticker_map:
                self.stats["duplicate_ticker_suffix"] += 1
                logger.error(
                    f"CRITICAL: Duplicate ticker suffix detected! "
                    f"Suffix: {suffix}, Existing ticker: {ticker_map[suffix]}, "
                    f"New ticker: {ticker}. This indicates malformed market data. "
                    f"REJECTING to prevent wrong-direction trade."
                )
                return None
            
            ticker_map[suffix] = ticker
        
        # Validate we have correct number of tickers
        expected_count = 3 if is_three_way else 2
        if len(ticker_map) != expected_count:
            self.stats["failed_validation"] += 1
            logger.error(
                f"CRITICAL: Expected exactly {expected_count} tickers, got {len(ticker_map)}. "
                f"Available suffixes: {list(ticker_map.keys())}. "
                f"Total tickers: {len(tickers)}. "
                f"Market type: {'3-way' if is_three_way else '2-way'}. "
                f"This indicates malformed market data. REJECTING to prevent wrong-direction trade."
            )
            return None
        
        return ticker_map
    
    def _validate_probabilities(
        self,
        home_prob: float,
        away_prob: float
    ) -> bool:
        """
        Validate that probabilities are valid for 2-way market.
        
        CRITICAL: Uses strict validation for financial trading accuracy.
        
        Checks:
        1. No negative probabilities
        2. Probabilities within [0, 1] range
        3. Sum equals 1.0 within reasonable tolerance for floating point errors
        4. Rejects extreme probabilities (<0.5% or >99.5%) as likely data errors
        
        Args:
            home_prob: Home team probability
            away_prob: Away team probability
            
        Returns:
            True if valid, False otherwise
        """
        # Check for negative probabilities (should never happen)
        if home_prob < 0 or away_prob < 0:
            logger.error(
                f"CRITICAL: Negative probability detected! "
                f"home={home_prob}, away={away_prob}. "
                f"This indicates a calculation error or data corruption."
            )
            return False
        
        # Check range [0, 1]
        if not (0 <= home_prob <= 1 and 0 <= away_prob <= 1):
            logger.error(
                f"CRITICAL: Probabilities out of range [0, 1]! "
                f"home={home_prob}, away={away_prob}. "
                f"This indicates a calculation error or data corruption."
            )
            return False
        
        # Check sum equals 1.0 within tolerance
        prob_sum = home_prob + away_prob
        if not math.isclose(prob_sum, 1.0, abs_tol=PROBABILITY_TOLERANCE):
            logger.error(
                f"CRITICAL: Probabilities don't sum to 1.0! "
                f"Sum: {prob_sum:.10f} (home={home_prob:.10f}, away={away_prob:.10f}). "
                f"Tolerance: ±{PROBABILITY_TOLERANCE} ({PROBABILITY_TOLERANCE*100}%). "
                f"This indicates a calculation error or bad data."
            )
            return False
        
        # REJECT extreme probabilities as likely data errors
        # Legitimate blowouts are rare in sports betting markets
        # Extreme probabilities usually indicate:
        # - Data corruption
        # - Wrong market type (e.g., spread instead of moneyline)
        # - API error
        if home_prob < EXTREME_PROBABILITY_THRESHOLD or home_prob > (1 - EXTREME_PROBABILITY_THRESHOLD):
            logger.error(
                f"REJECTED: Extreme home probability detected: {home_prob:.6f}. "
                f"Threshold: {EXTREME_PROBABILITY_THRESHOLD:.6f} ({EXTREME_PROBABILITY_THRESHOLD*100}%). "
                f"This likely indicates data corruption or wrong market type. "
                f"If this is a legitimate blowout, adjust EXTREME_PROBABILITY_THRESHOLD."
            )
            return False
        
        if away_prob < EXTREME_PROBABILITY_THRESHOLD or away_prob > (1 - EXTREME_PROBABILITY_THRESHOLD):
            logger.error(
                f"REJECTED: Extreme away probability detected: {away_prob:.6f}. "
                f"Threshold: {EXTREME_PROBABILITY_THRESHOLD:.6f} ({EXTREME_PROBABILITY_THRESHOLD*100}%). "
                f"This likely indicates data corruption or wrong market type. "
                f"If this is a legitimate blowout, adjust EXTREME_PROBABILITY_THRESHOLD."
            )
            return False
        
        return True
    
    def _validate_probabilities_three_way(
        self,
        home_prob: float,
        draw_prob: float,
        away_prob: float
    ) -> bool:
        """
        Validate that probabilities are valid for 3-way market (soccer).
        
        CRITICAL: Uses strict validation for financial trading accuracy.
        
        Checks:
        1. No negative probabilities
        2. Probabilities within [0, 1] range
        3. Sum equals 1.0 within reasonable tolerance for floating point errors
        4. Rejects extreme probabilities (<0.5% or >99.5%) as likely data errors
        
        Args:
            home_prob: Home team win probability
            draw_prob: Draw probability
            away_prob: Away team win probability
            
        Returns:
            True if valid, False otherwise
        """
        # Check for negative probabilities (should never happen)
        if home_prob < 0 or draw_prob < 0 or away_prob < 0:
            logger.error(
                f"CRITICAL: Negative probability detected in 3-way market! "
                f"home={home_prob}, draw={draw_prob}, away={away_prob}. "
                f"This indicates a calculation error or data corruption."
            )
            return False
        
        # Check range [0, 1]
        if not (0 <= home_prob <= 1 and 0 <= draw_prob <= 1 and 0 <= away_prob <= 1):
            logger.error(
                f"CRITICAL: Probabilities out of range [0, 1] in 3-way market! "
                f"home={home_prob}, draw={draw_prob}, away={away_prob}. "
                f"This indicates a calculation error or data corruption."
            )
            return False
        
        # Check sum equals 1.0 within tolerance
        prob_sum = home_prob + draw_prob + away_prob
        if not math.isclose(prob_sum, 1.0, abs_tol=PROBABILITY_TOLERANCE):
            logger.error(
                f"CRITICAL: 3-way probabilities don't sum to 1.0! "
                f"Sum: {prob_sum:.10f} (home={home_prob:.10f}, draw={draw_prob:.10f}, away={away_prob:.10f}). "
                f"Tolerance: ±{PROBABILITY_TOLERANCE} ({PROBABILITY_TOLERANCE*100}%). "
                f"This indicates a calculation error or bad data."
            )
            return False
        
        # REJECT extreme probabilities as likely data errors
        # For 3-way markets, extreme probabilities are even more suspicious
        if home_prob < EXTREME_PROBABILITY_THRESHOLD or home_prob > (1 - EXTREME_PROBABILITY_THRESHOLD):
            logger.error(
                f"REJECTED: Extreme home probability in 3-way market: {home_prob:.6f}. "
                f"Threshold: {EXTREME_PROBABILITY_THRESHOLD:.6f} ({EXTREME_PROBABILITY_THRESHOLD*100}%). "
                f"This likely indicates data corruption or wrong market type."
            )
            return False
        
        if draw_prob < EXTREME_PROBABILITY_THRESHOLD or draw_prob > (1 - EXTREME_PROBABILITY_THRESHOLD):
            logger.error(
                f"REJECTED: Extreme draw probability in 3-way market: {draw_prob:.6f}. "
                f"Threshold: {EXTREME_PROBABILITY_THRESHOLD:.6f} ({EXTREME_PROBABILITY_THRESHOLD*100}%). "
                f"This likely indicates data corruption or wrong market type."
            )
            return False
        
        if away_prob < EXTREME_PROBABILITY_THRESHOLD or away_prob > (1 - EXTREME_PROBABILITY_THRESHOLD):
            logger.error(
                f"REJECTED: Extreme away probability in 3-way market: {away_prob:.6f}. "
                f"Threshold: {EXTREME_PROBABILITY_THRESHOLD:.6f} ({EXTREME_PROBABILITY_THRESHOLD*100}%). "
                f"This likely indicates data corruption or wrong market type."
            )
            return False
        
        return True
    
    def get_stats(self) -> Dict:
        """
        Get side assignment statistics.
        
        Returns:
            Dict with statistics
        """
        total = self.stats["total_assignments"]
        
        if total == 0:
            return {**self.stats, "success_rate": "0.00%"}
        
        success_rate = self.stats["successful"] / total * 100
        
        return {
            **self.stats,
            "success_rate": f"{success_rate:.2f}%"
        }
    
    def reset_stats(self):
        """Reset statistics counters."""
        for key in self.stats:
            self.stats[key] = 0


# Utility functions

def assign_sides(
    match_result,
    normalized_event: Dict
) -> Optional[SideAssignment]:
    """
    Standalone function to assign sides.
    
    Args:
        match_result: MatchResult from Stage 3
        normalized_event: Normalized event from Stage 2
        
    Returns:
        SideAssignment or None
    """
    assigner = SideAssigner()
    return assigner.assign(match_result, normalized_event)


def validate_side_assignment(assignment: SideAssignment) -> bool:
    """
    Validate a side assignment.
    
    Uses strict validation for financial trading accuracy while accounting
    for floating point rounding from vig removal operations.
    
    Args:
        assignment: SideAssignment to validate
        
    Returns:
        True if valid, False otherwise
    """
    # Check we have exactly 2 outcomes, or 3 when a TIE outcome is present.
    has_tie = "TIE" in assignment.team_codes
    expected_count = 3 if has_tie else 2
    if len(assignment.team_codes) != expected_count:
        return False
    
    # Check probabilities sum to 1.0 with tolerance for floating point errors
    total_prob = sum(
        data["fair_prob"] 
        for data in assignment.team_assignments.values()
    )
    if not math.isclose(total_prob, 1.0, abs_tol=PROBABILITY_TOLERANCE):
        return False
    
    # Check probabilities are in valid range [0, 1]
    for team_code, data in assignment.team_assignments.items():
        prob = data["fair_prob"]
        if not (0 <= prob <= 1):
            return False
        # Check for negative probabilities
        if prob < 0:
            return False
    
    # Check tickers are different
    tickers = [data["ticker"] for data in assignment.team_assignments.values()]
    if len(set(tickers)) != len(tickers):
        return False
    
    # Check team codes are different
    if len(set(assignment.team_codes)) != len(assignment.team_codes):
        return False
    
    return True



def is_neutral_site_event(normalized_event: Dict) -> bool:
    """
    Detect if an event is at a neutral site.
    
    Neutral site indicators:
    - Event description contains "neutral", "vs" (not "at")
    - Special events: Super Bowl, NCAA tournament, bowl games
    - International games
    
    Args:
        normalized_event: Normalized event from Stage 2
        
    Returns:
        True if likely neutral site, False otherwise
        
    Examples:
        >>> event = {"event_description": "Super Bowl LX"}
        >>> is_neutral_site_event(event)
        True
        
        >>> event = {"event_description": "Lakers at Warriors"}
        >>> is_neutral_site_event(event)
        False
    """
    # Check event description for neutral site indicators
    description = normalized_event.get("event_description", "").lower()
    
    # Explicit neutral site keywords
    neutral_keywords = [
        "neutral site",
        "neutral venue",
        "super bowl",
        "ncaa tournament",
        "march madness",
        "final four",
        "bowl game",
        "international game",
        "world cup",
        "olympics"
    ]
    
    for keyword in neutral_keywords:
        if keyword in description:
            logger.info(f"Detected neutral site event: {description}")
            return True
    
    # Check for "vs" instead of "at" (common neutral site notation)
    # But be careful: some sources use "vs" for all games
    if " vs " in description and " at " not in description:
        # Additional check: look for venue name
        venue_keywords = ["stadium", "arena", "center", "dome", "field"]
        if any(keyword in description for keyword in venue_keywords):
            logger.info(f"Possible neutral site event (vs + venue): {description}")
            return True
    
    return False


