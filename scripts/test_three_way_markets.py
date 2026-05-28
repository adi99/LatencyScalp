"""
Test 3-way market support (soccer/football)

Tests the complete pipeline with mock 3-way market data.
"""

import sys
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from src.utils.vig_removal import VigRemover
from src.matching.team_aliases import get_team_code


def test_three_way_devig():
    """Test 3-way vig removal."""
    print("=" * 60)
    print("TEST 1: 3-Way Vig Removal")
    print("=" * 60)
    
    # Example: Arsenal vs Chelsea
    # Home (Arsenal): +110 (2.10 decimal)
    # Draw: +240 (3.40 decimal)
    # Away (Chelsea): +220 (3.20 decimal)
    
    home_decimal = 2.10
    draw_decimal = 3.40
    away_decimal = 3.20
    
    # Calculate implied probabilities (with vig)
    home_implied = 1.0 / home_decimal
    draw_implied = 1.0 / draw_decimal
    away_implied = 1.0 / away_decimal
    total_implied = home_implied + draw_implied + away_implied
    vig = total_implied - 1.0
    
    print(f"\nInput odds:")
    print(f"  Home: {home_decimal:.2f} (implied: {home_implied:.4f})")
    print(f"  Draw: {draw_decimal:.2f} (implied: {draw_implied:.4f})")
    print(f"  Away: {away_decimal:.2f} (implied: {away_implied:.4f})")
    print(f"  Total: {total_implied:.4f} (vig: {vig:.2%})")
    
    # Remove vig
    remover = VigRemover(method="multiplicative")
    fair_home, fair_draw, fair_away = remover.remove_vig_three_way(
        home_decimal, draw_decimal, away_decimal
    )
    
    # Convert to probabilities
    fair_home_prob = remover.decimal_to_probability(fair_home)
    fair_draw_prob = remover.decimal_to_probability(fair_draw)
    fair_away_prob = remover.decimal_to_probability(fair_away)
    
    print(f"\nFair odds (vig removed):")
    print(f"  Home: {fair_home:.2f} (prob: {fair_home_prob:.4f})")
    print(f"  Draw: {fair_draw:.2f} (prob: {fair_draw_prob:.4f})")
    print(f"  Away: {fair_away:.2f} (prob: {fair_away_prob:.4f})")
    print(f"  Total: {fair_home_prob + fair_draw_prob + fair_away_prob:.4f}")
    
    # Validate
    prob_sum = fair_home_prob + fair_draw_prob + fair_away_prob
    assert abs(prob_sum - 1.0) < 0.0001, f"Probabilities don't sum to 1.0: {prob_sum}"
    
    print("\n✓ Test passed: Probabilities sum to 1.0")


def test_draw_team_code():
    """Test draw team code lookup."""
    print("\n" + "=" * 60)
    print("TEST 2: Draw Team Code Lookup")
    print("=" * 60)
    
    # Test draw lookup for various soccer series. Kalshi uses TIE as the
    # canonical ticker suffix for draw outcomes.
    soccer_series = [
        "KXEPLGAME",
        "KXLALIGAGAME",
        "KXBUNDESLIGAGAME",
        "KXSERIEAGAME",
        "KXMLSGAME",
        "KXUCLGAME"
    ]
    
    for series in soccer_series:
        draw_code = get_team_code("draw", series)
        print(f"  {series}: draw -> {draw_code}")
        assert draw_code == "TIE", f"Expected 'TIE', got '{draw_code}'"
    
    print("\n✓ Test passed: TIE recognized for all soccer series")


def test_team_code_lookup():
    """Test team code lookup for soccer teams."""
    print("\n" + "=" * 60)
    print("TEST 3: Soccer Team Code Lookup")
    print("=" * 60)
    
    # Test EPL teams
    epl_teams = [
        ("arsenal", "ARS"),
        ("chelsea", "CHE"),
        ("manchester united", "MUN"),
        ("liverpool", "LIV"),
        ("manchester city", "MCI"),
    ]
    
    print("\nEPL Teams:")
    for team_name, expected_code in epl_teams:
        code = get_team_code(team_name, "KXEPLGAME")
        print(f"  {team_name} -> {code}")
        assert code == expected_code, f"Expected '{expected_code}', got '{code}'"
    
    print("\n✓ Test passed: All EPL team codes correct")


def test_ticker_suffix_extraction():
    """Test ticker suffix extraction with TIE."""
    print("\n" + "=" * 60)
    print("TEST 4: Ticker Suffix Extraction")
    print("=" * 60)
    
    from src.matching.ticker_utils import extract_ticker_suffix
    
    test_cases = [
        ("KXEPLGAME-26MAY13ARSCHE-ARS", "ARS"),
        ("KXEPLGAME-26MAY13ARSCHE-TIE", "TIE"),
        ("KXEPLGAME-26MAY13ARSCHE-CHE", "CHE"),
        ("KXLALIGAGAME-26MAY13RMAFCB-RMA", "RMA"),
        ("KXLALIGAGAME-26MAY13RMAFCB-TIE", "TIE"),
        ("KXLALIGAGAME-26MAY13RMAFCB-FCB", "FCB"),
    ]
    
    print("\nTicker suffix extraction:")
    for ticker, expected_suffix in test_cases:
        suffix = extract_ticker_suffix(ticker)
        print(f"  {ticker} -> {suffix}")
        assert suffix == expected_suffix, f"Expected '{expected_suffix}', got '{suffix}'"
    
    print("\n✓ Test passed: All suffixes extracted correctly (including TIE)")


def test_probability_validation():
    """Test 3-way probability validation."""
    print("\n" + "=" * 60)
    print("TEST 5: 3-Way Probability Validation")
    print("=" * 60)
    
    from src.matching.side_assigner import SideAssigner
    
    assigner = SideAssigner()
    
    # Valid 3-way probabilities
    valid_cases = [
        (0.45, 0.28, 0.27, "Balanced match"),
        (0.60, 0.25, 0.15, "Home favorite"),
        (0.20, 0.30, 0.50, "Away favorite"),
        (0.33, 0.34, 0.33, "Even match"),
    ]
    
    print("\nValid 3-way probabilities:")
    for home, draw, away, desc in valid_cases:
        result = assigner._validate_probabilities_three_way(home, draw, away)
        print(f"  {desc}: {home:.2f} / {draw:.2f} / {away:.2f} -> {result}")
        assert result, f"Should be valid: {desc}"
    
    # Invalid 3-way probabilities
    invalid_cases = [
        (0.50, 0.30, 0.30, "Sum > 1.0"),
        (0.40, 0.20, 0.20, "Sum < 1.0"),
        (-0.10, 0.50, 0.60, "Negative probability"),
        (0.998, 0.001, 0.001, "Extreme probability"),
    ]
    
    print("\nInvalid 3-way probabilities:")
    for home, draw, away, desc in invalid_cases:
        result = assigner._validate_probabilities_three_way(home, draw, away)
        print(f"  {desc}: {home:.2f} / {draw:.2f} / {away:.2f} -> {result}")
        assert not result, f"Should be invalid: {desc}"
    
    print("\n✓ Test passed: Probability validation works correctly")


def main():
    """Run all tests."""
    print("\n" + "=" * 60)
    print("3-WAY MARKET SUPPORT TESTS")
    print("=" * 60)
    
    tests = [
        test_three_way_devig,
        test_draw_team_code,
        test_team_code_lookup,
        test_ticker_suffix_extraction,
        test_probability_validation,
    ]
    
    passed = 0
    failed = 0
    
    for test in tests:
        try:
            test()
            passed += 1
        except Exception as e:
            print(f"\n✗ Test failed: {e}")
            import traceback
            traceback.print_exc()
            failed += 1
    
    print("\n" + "=" * 60)
    print("TEST SUMMARY")
    print("=" * 60)
    print(f"Passed: {passed}/{len(tests)}")
    print(f"Failed: {failed}/{len(tests)}")
    
    if failed == 0:
        print("\n✓ All tests passed!")
        return 0
    else:
        print(f"\n✗ {failed} test(s) failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
