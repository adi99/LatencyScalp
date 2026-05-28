"""
Test script for Side Assigner fallback logic fix.

Tests the critical fix that prevents wrong-direction trades when team codes
are not in aliases.
"""

import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.matching.side_assigner import SideAssigner
from src.matching.matcher import MatchResult


def test_missing_team_aliases():
    """
    Test that side assigner REJECTS matches when team codes not in aliases.
    
    This prevents the dangerous fallback that could cause wrong-direction trades.
    """
    print("\n" + "="*80)
    print("TEST 1: Missing Team Aliases (Should REJECT)")
    print("="*80)
    
    assigner = SideAssigner()
    
    # Create a normalized event with team names NOT in aliases
    normalized_event = {
        "sport": "KXNBA",
        "home_name_cleaned": "golden state warriors typo",  # NOT in aliases
        "away_name_cleaned": "memphis grizzlies typo",      # NOT in aliases
        "fair_home_prob": 0.65,
        "fair_away_prob": 0.35,
        "event_id": "test_123",
        "game_date_et": "2026-05-11"
    }
    
    # Create a match result
    match_result = MatchResult(
        tickers=[
            "KXNBA-26MAY11GSWMEM-GSW",
            "KXNBA-26MAY11GSWMEM-MEM"
        ],
        confidence="high",
        tier=1,
        event_ticker="KXNBA-26MAY11GSWMEM"
    )
    
    # Try to assign sides
    assignment = assigner.assign(match_result, normalized_event)
    
    # Should be None (rejected)
    if assignment is None:
        print("✅ PASS: Assignment correctly REJECTED when team codes not in aliases")
        print(f"   Stats: {assigner.get_stats()}")
        print(f"   Missing aliases counter: {assigner.stats['missing_team_aliases']}")
    else:
        print("❌ FAIL: Assignment should have been rejected!")
        print(f"   Got: {assignment}")
        return False
    
    return True


def test_team_code_mismatch():
    """
    Test that side assigner REJECTS when Pinnacle and Kalshi team codes don't match.
    
    This catches cases where the matcher returned the wrong game.
    """
    print("\n" + "="*80)
    print("TEST 2: Team Code Mismatch (Should REJECT)")
    print("="*80)
    
    assigner = SideAssigner()
    
    # Create a normalized event for Warriors vs Grizzlies
    normalized_event = {
        "sport": "KXNBA",
        "home_name_cleaned": "golden state warriors",  # GSW
        "away_name_cleaned": "memphis grizzlies",      # MEM
        "fair_home_prob": 0.65,
        "fair_away_prob": 0.35,
        "event_id": "test_456",
        "game_date_et": "2026-05-11"
    }
    
    # Create a match result for DIFFERENT teams (Lakers vs Clippers)
    # This simulates a matching error
    match_result = MatchResult(
        tickers=[
            "KXNBA-26MAY11LALLAC-LAL",
            "KXNBA-26MAY11LALLAC-LAC"
        ],
        confidence="high",
        tier=1,
        event_ticker="KXNBA-26MAY11LALLAC"
    )
    
    # Try to assign sides
    assignment = assigner.assign(match_result, normalized_event)
    
    # Should be None (rejected due to team code mismatch)
    if assignment is None:
        print("✅ PASS: Assignment correctly REJECTED due to team code mismatch")
        print(f"   Stats: {assigner.get_stats()}")
        print(f"   Mismatch counter: {assigner.stats['team_code_mismatch']}")
    else:
        print("❌ FAIL: Assignment should have been rejected due to mismatch!")
        print(f"   Got: {assignment}")
        return False
    
    return True


def test_valid_assignment():
    """
    Test that side assigner ACCEPTS valid assignments.
    
    This ensures the fix doesn't break normal operation.
    """
    print("\n" + "="*80)
    print("TEST 3: Valid Assignment (Should ACCEPT)")
    print("="*80)
    
    assigner = SideAssigner()
    
    # Create a normalized event with team names IN aliases
    normalized_event = {
        "sport": "KXNBA",
        "home_name_cleaned": "golden state warriors",  # GSW - in aliases
        "away_name_cleaned": "memphis grizzlies",      # MEM - in aliases
        "fair_home_prob": 0.65,
        "fair_away_prob": 0.35,
        "event_id": "test_789",
        "game_date_et": "2026-05-11"
    }
    
    # Create a matching result for the SAME teams
    match_result = MatchResult(
        tickers=[
            "KXNBA-26MAY11GSWMEM-GSW",
            "KXNBA-26MAY11GSWMEM-MEM"
        ],
        confidence="high",
        tier=1,
        event_ticker="KXNBA-26MAY11GSWMEM"
    )
    
    # Try to assign sides
    assignment = assigner.assign(match_result, normalized_event)
    
    # Should succeed
    if assignment is not None:
        print("✅ PASS: Assignment correctly ACCEPTED for valid match")
        print(f"   Team assignments: {assignment.team_assignments}")
        print(f"   Stats: {assigner.get_stats()}")
        
        # Validate the assignment
        gsw_assignment = assignment.team_assignments.get("GSW")
        mem_assignment = assignment.team_assignments.get("MEM")
        
        if gsw_assignment and mem_assignment:
            print(f"   GSW: {gsw_assignment['ticker']} @ {gsw_assignment['fair_prob']:.4f}")
            print(f"   MEM: {mem_assignment['ticker']} @ {mem_assignment['fair_prob']:.4f}")
            
            # Verify probabilities are correct
            if gsw_assignment['fair_prob'] == 0.65 and mem_assignment['fair_prob'] == 0.35:
                print("   ✅ Probabilities correctly assigned")
            else:
                print("   ❌ Probabilities incorrect!")
                return False
        else:
            print("   ❌ Team assignments missing!")
            return False
    else:
        print("❌ FAIL: Assignment should have been accepted!")
        return False
    
    return True


def test_ticker_suffix_validation():
    """
    Test that side assigner validates ticker suffixes match team codes.
    """
    print("\n" + "="*80)
    print("TEST 4: Ticker Suffix Validation")
    print("="*80)
    
    assigner = SideAssigner()
    
    # Create a normalized event
    normalized_event = {
        "sport": "KXNBA",
        "home_name_cleaned": "golden state warriors",
        "away_name_cleaned": "memphis grizzlies",
        "fair_home_prob": 0.65,
        "fair_away_prob": 0.35,
        "event_id": "test_suffix",
        "game_date_et": "2026-05-11"
    }
    
    # Create a match result with WRONG suffixes (simulates a bug)
    # Event ticker says GSWMEM but market tickers have wrong suffixes
    match_result = MatchResult(
        tickers=[
            "KXNBA-26MAY11GSWMEM-LAL",  # WRONG suffix!
            "KXNBA-26MAY11GSWMEM-LAC"   # WRONG suffix!
        ],
        confidence="high",
        tier=1,
        event_ticker="KXNBA-26MAY11GSWMEM"
    )
    
    # Try to assign sides
    assignment = assigner.assign(match_result, normalized_event)
    
    # Should be None (rejected due to missing tickers)
    if assignment is None:
        print("✅ PASS: Assignment correctly REJECTED due to ticker suffix mismatch")
        print(f"   Stats: {assigner.get_stats()}")
    else:
        print("❌ FAIL: Assignment should have been rejected!")
        print(f"   Got: {assignment}")
        return False
    
    return True


def main():
    """Run all tests."""
    print("\n" + "="*80)
    print("SIDE ASSIGNER FALLBACK LOGIC FIX - TEST SUITE")
    print("="*80)
    print("\nTesting critical fix that prevents wrong-direction trades")
    print("when team codes are not in aliases or when there are mismatches.")
    
    tests = [
        ("Missing Team Aliases", test_missing_team_aliases),
        ("Team Code Mismatch", test_team_code_mismatch),
        ("Valid Assignment", test_valid_assignment),
        ("Ticker Suffix Validation", test_ticker_suffix_validation)
    ]
    
    results = []
    for test_name, test_func in tests:
        try:
            result = test_func()
            results.append((test_name, result))
        except Exception as e:
            print(f"\n❌ EXCEPTION in {test_name}: {e}")
            import traceback
            traceback.print_exc()
            results.append((test_name, False))
    
    # Summary
    print("\n" + "="*80)
    print("TEST SUMMARY")
    print("="*80)
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{status}: {test_name}")
    
    print(f"\nTotal: {passed}/{total} tests passed")
    
    if passed == total:
        print("\n🎉 ALL TESTS PASSED! The fallback logic fix is working correctly.")
        return 0
    else:
        print("\n⚠️  SOME TESTS FAILED! Review the output above.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
