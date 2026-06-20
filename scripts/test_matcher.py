"""
Test script for Stage 3: Market Matcher

This script tests the three-tier matching cascade.
"""

import asyncio
import sys
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from src.matching import MarketMatcher, MatchResult
from src.matching.team_aliases import get_team_code
from src.utils.logger import get_logger

logger = get_logger(__name__)


def test_team_aliases():
    """Test the TEAM_ALIASES dictionary."""
    
    logger.info("=" * 60)
    logger.info("Testing Team Aliases")
    logger.info("=" * 60)
    
    test_cases = [
        # NBA
        ("golden state warriors", "KXNBA", "GSW"),
        ("warriors", "KXNBA", "GSW"),
        ("los angeles lakers", "KXNBA", "LAL"),
        ("lakers", "KXNBA", "LAL"),
        
        # NFL
        ("kansas city chiefs", "KXNFL", "KC"),
        ("chiefs", "KXNFL", "KC"),
        ("new england patriots", "KXNFL", "NE"),
        ("pats", "KXNFL", "NE"),
        
        # MLB
        ("new york yankees", "KXMLB", "NYY"),
        ("yankees", "KXMLB", "NYY"),
        ("los angeles dodgers", "KXMLB", "LAD"),
        ("dodgers", "KXMLB", "LAD"),
        
        # NHL
        ("toronto maple leafs", "KXNHL", "TOR"),
        ("leafs", "KXNHL", "TOR"),
        ("vegas golden knights", "KXNHL", "VGK"),
        
        # EPL
        ("manchester city", "KXEPLGAME", "MCI"),
        ("man city", "KXEPLGAME", "MCI"),
        ("liverpool", "KXEPLGAME", "LIV"),
    ]
    
    passed = 0
    failed = 0
    
    for team_name, sport, expected_code in test_cases:
        code = get_team_code(team_name, sport)
        
        if code == expected_code:
            logger.info(f"✓ {team_name:30s} ({sport:10s}) → {code}")
            passed += 1
        else:
            logger.error(f"✗ {team_name:30s} ({sport:10s}) → {code} (expected {expected_code})")
            failed += 1
    
    logger.info(f"\nTeam Aliases: {passed} passed, {failed} failed")
    return failed == 0


async def test_matcher_mock():
    """Test the matcher with mock data (no actual Kalshi connection)."""
    
    logger.info("\n" + "=" * 60)
    logger.info("Testing Matcher (Mock Mode)")
    logger.info("=" * 60)
    
    # Create a mock market index
    class MockMarketIndex:
        def __init__(self):
            # Mock some markets
            self.composite_lookup = {
                ("KXNBA", "GSW", "LAL", "2026-05-11", 1): [
                    "KXNBA-26MAY11GSWLAL-GSW",
                    "KXNBA-26MAY11GSWLAL-LAL"
                ],
                ("KXNFL", "KC", "BUF", "2026-05-11", 1): [
                    "KXNFL-26MAY11KCBUF-KC",
                    "KXNFL-26MAY11KCBUF-BUF"
                ]
            }
            
            self.title_list = [
                ("Will GSW win vs LAL?", "KXNBA-26MAY11GSWLAL-GSW"),
                ("Will LAL win vs GSW?", "KXNBA-26MAY11GSWLAL-LAL"),
                ("Will KC win vs BUF?", "KXNFL-26MAY11KCBUF-KC"),
                ("Will BUF win vs KC?", "KXNFL-26MAY11KCBUF-BUF"),
            ]
            
            self.event_lookup = {
                "KXNBA-26MAY11GSWLAL": [
                    "KXNBA-26MAY11GSWLAL-GSW",
                    "KXNBA-26MAY11GSWLAL-LAL"
                ],
                "KXNFL-26MAY11KCBUF": [
                    "KXNFL-26MAY11KCBUF-KC",
                    "KXNFL-26MAY11KCBUF-BUF"
                ]
            }
            
            self.market_metadata = {
                "KXNBA-26MAY11GSWLAL-GSW": {
                    "event_ticker": "KXNBA-26MAY11GSWLAL"
                },
                "KXNFL-26MAY11KCBUF-KC": {
                    "event_ticker": "KXNFL-26MAY11KCBUF"
                }
            }
        
        def lookup_by_composite_key(self, series, away_code, home_code, date, game_number=1):
            return self.composite_lookup.get(
                (series, away_code, home_code, date, game_number),
                [],
            )

        def is_market_closing_soon(self, ticker, buffer_seconds):
            return False
        
        def get_title_list(self):
            return self.title_list
        
        def lookup_by_event_ticker(self, event_ticker):
            return self.event_lookup.get(event_ticker, [])
        
        def get_market_metadata(self, ticker):
            return self.market_metadata.get(ticker)
    
    # Create matcher
    mock_index = MockMarketIndex()
    matcher = MarketMatcher(mock_index)
    
    # Test cases
    test_cases = [
        {
            "name": "Tier 1: NBA - Direct match",
            "event": {
                "event_id": "1",
                "sport": "KXNBA",
                "home_name_cleaned": "golden state warriors",
                "away_name_cleaned": "los angeles lakers",
                "game_date_et": "2026-05-11",
                "home_name_original": "Golden State Warriors",
                "away_name_original": "Los Angeles Lakers"
            },
            "expected_tier": 1,
            "should_match": True
        },
        {
            "name": "Tier 1: NFL - Direct match with nickname",
            "event": {
                "event_id": "2",
                "sport": "KXNFL",
                "home_name_cleaned": "chiefs",
                "away_name_cleaned": "buffalo bills",
                "game_date_et": "2026-05-11",
                "home_name_original": "Chiefs",
                "away_name_original": "Buffalo Bills"
            },
            "expected_tier": 1,
            "should_match": True
        },
        {
            "name": "Tier 2: Fuzzy match",
            "event": {
                "event_id": "3",
                "sport": "KXNBA",
                "home_name_cleaned": "gs warriors",  # Variation not in aliases
                "away_name_cleaned": "la lakers",
                "game_date_et": "2026-05-11",
                "home_name_original": "GS Warriors",
                "away_name_original": "LA Lakers"
            },
            "expected_tier": 2,
            "should_match": True
        },
        {
            "name": "No match: Unknown teams",
            "event": {
                "event_id": "4",
                "sport": "KXNBA",
                "home_name_cleaned": "unknown team a",
                "away_name_cleaned": "unknown team b",
                "game_date_et": "2026-05-11",
                "home_name_original": "Unknown Team A",
                "away_name_original": "Unknown Team B"
            },
            "expected_tier": None,
            "should_match": False
        }
    ]
    
    passed = 0
    failed = 0
    
    for test_case in test_cases:
        logger.info(f"\nTest: {test_case['name']}")
        logger.info("-" * 60)
        
        result = await matcher.match(test_case["event"])
        
        if test_case["should_match"]:
            if result:
                logger.info(f"✓ Match found")
                logger.info(f"  Tier: {result.tier}")
                logger.info(f"  Confidence: {result.confidence}")
                logger.info(f"  Tickers: {result.tickers}")
                if result.score:
                    logger.info(f"  Score: {result.score:.1f}")
                
                if result.tier == test_case["expected_tier"]:
                    logger.info(f"  ✓ Correct tier")
                    passed += 1
                else:
                    logger.error(f"  ✗ Wrong tier (expected {test_case['expected_tier']})")
                    failed += 1
            else:
                logger.error("✗ Expected match but got None")
                failed += 1
        else:
            if result is None:
                logger.info("✓ Correctly returned None")
                passed += 1
            else:
                logger.error(f"✗ Expected None but got match: {result}")
                failed += 1
    
    # Show statistics
    logger.info("\n" + "=" * 60)
    logger.info("Matcher Statistics")
    logger.info("=" * 60)
    stats = await matcher.get_stats()
    for key, value in stats.items():
        logger.info(f"  {key}: {value}")
    
    # Show unmapped events
    unmapped = await matcher.get_unmapped_events()
    if unmapped:
        logger.info(f"\nUnmapped events: {len(unmapped)}")
        for event in unmapped:
            logger.info(f"  - {event['sport']} {event['home']} vs {event['away']}")
    
    logger.info(f"\nMatcher Tests: {passed} passed, {failed} failed")
    return failed == 0


async def main_async():
    """Run all tests."""
    
    logger.info("=" * 60)
    logger.info("Stage 3: Market Matcher Tests")
    logger.info("=" * 60)
    
    # Test team aliases
    aliases_ok = test_team_aliases()
    
    # Test matcher
    matcher_ok = await test_matcher_mock()
    
    # Summary
    logger.info("\n" + "=" * 60)
    logger.info("Test Summary")
    logger.info("=" * 60)
    
    if aliases_ok and matcher_ok:
        logger.info("✓ All tests passed!")
        return 0
    else:
        logger.error("✗ Some tests failed")
        return 1


def main():
    return asyncio.run(main_async())


if __name__ == "__main__":
    sys.exit(main())
