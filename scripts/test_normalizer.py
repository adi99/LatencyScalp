"""
Test script for Stage 2: Pinnacle Event Normalizer

This script tests the normalization of Pinnacle/Pinnodds stream messages.
"""

import sys
from pathlib import Path
from datetime import datetime, timezone

# Add project root to path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from src.matching.normalizer import PinnacleNormalizer
from src.utils.logger import get_logger

logger = get_logger(__name__)


def test_normalizer():
    """Test the Pinnacle event normalizer."""
    
    logger.info("=" * 60)
    logger.info("Testing Stage 2: Pinnacle Event Normalizer")
    logger.info("=" * 60)
    
    # Initialize normalizer
    normalizer = PinnacleNormalizer()
    
    # Test cases (Pinnacle API format)
    test_cases = [
        {
            "name": "NBA Game - Standard",
            "message": {
                "sportId": 4,
                "last": 1234567890,
                "leagues": [{
                    "id": 487,
                    "events": [{
                        "id": 12345,
                        "starts": "2026-05-12T02:00:00Z",  # 10 PM ET on May 11
                        "home": "Golden State Warriors",
                        "away": "Memphis Grizzlies",
                        "periods": [{
                            "number": 0,
                            "lineId": 123456,
                            "moneyline": {"home": -145, "away": 125}
                        }]
                    }]
                }]
            },
            "should_pass": True
        },
        {
            "name": "NFL Game - With Punctuation",
            "message": {
                "sportId": 3,
                "last": 1234567891,
                "leagues": [{
                    "id": 488,
                    "events": [{
                        "id": 23456,
                        "starts": "2026-05-11T17:00:00Z",  # 1 PM ET
                        "home": "St. Louis Rams",
                        "away": "New England Patriots",
                        "periods": [{
                            "number": 0,
                            "lineId": 123457,
                            "moneyline": {"home": 110, "away": -130}
                        }]
                    }]
                }]
            },
            "should_pass": True
        },
        {
            "name": "MLB Game - Close Odds",
            "message": {
                "sportId": 15,
                "last": 1234567892,
                "leagues": [{
                    "id": 489,
                    "events": [{
                        "id": 34567,
                        "starts": "2026-05-11T22:00:00Z",  # 6 PM ET
                        "home": "Los Angeles Dodgers",
                        "away": "San Francisco Giants",
                        "periods": [{
                            "number": 0,
                            "lineId": 123458,
                            "moneyline": {"home": -105, "away": 100}
                        }]
                    }]
                }]
            },
            "should_pass": True
        },
        {
            "name": "EPL Game - Soccer with Accents",
            "message": {
                "sportId": 29,
                "last": 1234567893,
                "leagues": [{
                    "id": 490,
                    "events": [{
                        "id": 45678,
                        "starts": "2026-05-11T15:00:00Z",  # 11 AM ET
                        "home": "Atlético Madrid",
                        "away": "Liverpool FC",
                        "periods": [{
                            "number": 0,
                            "lineId": 123459,
                            "moneyline": {"home": -120, "away": 105}
                        }]
                    }]
                }]
            },
            "should_pass": True
        },
        {
            "name": "First Half - Should Filter",
            "message": {
                "sportId": 4,
                "last": 1234567894,
                "leagues": [{
                    "id": 491,
                    "events": [{
                        "id": 56789,
                        "starts": "2026-05-11T19:00:00Z",
                        "home": "Boston Celtics",
                        "away": "Miami Heat",
                        "periods": [{
                            "number": 1,  # First half, not full game
                            "lineId": 123460,
                            "moneyline": {"home": -110, "away": 105}
                        }]
                    }]
                }]
            },
            "should_pass": False
        },
        {
            "name": "Unsupported Sport - Should Filter",
            "message": {
                "sportId": 999,  # Unknown sport
                "last": 1234567895,
                "leagues": [{
                    "id": 492,
                    "events": [{
                        "id": 67890,
                        "starts": "2026-05-11T19:00:00Z",
                        "home": "Team A",
                        "away": "Team B",
                        "periods": [{
                            "number": 0,
                            "lineId": 123461,
                            "moneyline": {"home": -110, "away": 105}
                        }]
                    }]
                }]
            },
            "should_pass": False
        },
        {
            "name": "Missing Moneyline - Should Fail",
            "message": {
                "sportId": 4,
                "last": 1234567896,
                "leagues": [{
                    "id": 493,
                    "events": [{
                        "id": 78901,
                        "starts": "2026-05-11T19:00:00Z",
                        "home": "Chicago Bulls",
                        "away": "Detroit Pistons",
                        "periods": [{
                            "number": 0,
                            "lineId": 123462
                            # Missing moneyline
                        }]
                    }]
                }]
            },
            "should_pass": False
        }
    ]
    
    # Run tests
    passed = 0
    failed = 0
    
    for i, test_case in enumerate(test_cases, 1):
        logger.info(f"\n{i}. Testing: {test_case['name']}")
        logger.info("-" * 60)
        
        result = normalizer.normalize(test_case["message"])
        
        if test_case["should_pass"]:
            if result:
                logger.info("✓ PASS - Event normalized successfully")
                logger.info(f"  Event ID: {result['event_id']}")
                logger.info(f"  Sport: {result['sport']}")
                logger.info(f"  Game Date (ET): {result['game_date_et']}")
                logger.info(f"  Home: {result['home_name_cleaned']} (original: {result['home_name_original']})")
                logger.info(f"  Away: {result['away_name_cleaned']} (original: {result['away_name_original']})")
                logger.info(f"  Fair Home Prob: {result['fair_home_prob']:.4f}")
                logger.info(f"  Fair Away Prob: {result['fair_away_prob']:.4f}")
                logger.info(f"  Prob Sum: {result['fair_home_prob'] + result['fair_away_prob']:.4f}")
                passed += 1
            else:
                logger.error("✗ FAIL - Expected normalization to succeed but got None")
                failed += 1
        else:
            if result is None:
                logger.info("✓ PASS - Event correctly filtered/rejected")
                passed += 1
            else:
                logger.error("✗ FAIL - Expected None but got result")
                failed += 1
    
    # Show statistics
    logger.info("\n" + "=" * 60)
    logger.info("Normalizer Statistics")
    logger.info("=" * 60)
    stats = normalizer.get_stats()
    for key, value in stats.items():
        logger.info(f"  {key}: {value}")
    
    # Test results
    logger.info("\n" + "=" * 60)
    logger.info("Test Results")
    logger.info("=" * 60)
    logger.info(f"  Passed: {passed}/{len(test_cases)}")
    logger.info(f"  Failed: {failed}/{len(test_cases)}")
    
    if failed == 0:
        logger.info("\n✓ All tests passed!")
    else:
        logger.error(f"\n✗ {failed} test(s) failed")
    
    # Test utility functions
    logger.info("\n" + "=" * 60)
    logger.info("Testing Utility Functions")
    logger.info("=" * 60)
    
    from src.matching.normalizer import (
        american_to_decimal,
        american_odds_to_probability
    )
    from src.utils.vig_removal import VigRemover
    
    # Test odds conversion
    logger.info("\n1. American to Decimal Odds")
    test_odds = [
        (-145, "Favorite"),
        (125, "Underdog"),
        (-110, "Near even favorite"),
        (100, "Even underdog")
    ]
    
    for odds, desc in test_odds:
        decimal = american_to_decimal(odds)
        prob = american_odds_to_probability(odds)
        logger.info(f"  {odds:+4d} ({desc:20s}) → {decimal:.4f} decimal → {prob:.4f} prob ({prob*100:.2f}%)")
    
    # Test vig stripping using VigRemover
    logger.info("\n2. Vig Stripping (using VigRemover)")
    vig_remover = VigRemover(method="multiplicative")
    
    test_vig = [
        (-145, 125, "NBA game"),
        (-110, 105, "Close game"),
        (100, 100, "Even odds")
    ]
    
    for home_odds, away_odds, desc in test_vig:
        home_decimal = american_to_decimal(home_odds)
        away_decimal = american_to_decimal(away_odds)
        
        home_prob = 1.0 / home_decimal
        away_prob = 1.0 / away_decimal
        vig = (home_prob + away_prob - 1.0) * 100
        
        fair_home_decimal, fair_away_decimal = vig_remover.remove_vig_two_way(home_decimal, away_decimal)
        fair_home_prob = vig_remover.decimal_to_probability(fair_home_decimal)
        fair_away_prob = vig_remover.decimal_to_probability(fair_away_decimal)
        
        logger.info(f"  {desc}")
        logger.info(f"    Before: {home_prob:.4f} + {away_prob:.4f} = {home_prob+away_prob:.4f} (vig: {vig:.2f}%)")
        logger.info(f"    After:  {fair_home_prob:.4f} + {fair_away_prob:.4f} = {fair_home_prob+fair_away_prob:.4f}")
    
    logger.info("\n" + "=" * 60)
    logger.info("✓ Stage 2 Test Complete!")
    logger.info("=" * 60)
    
    return failed == 0


if __name__ == "__main__":
    success = test_normalizer()
    sys.exit(0 if success else 1)
