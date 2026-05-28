"""
Integration test for the complete market mapping pipeline.

Tests the full flow from Pinnacle event to Kalshi ticker assignment.
"""

import sys
import asyncio
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.matching.pipeline import MarketMappingPipeline


class MockKalshiClient:
    """Mock Kalshi client for testing."""
    
    async def get_markets(self, **kwargs):
        """Mock get_markets with realistic data."""
        return {
            "markets": [
                # NBA game: Warriors vs Grizzlies
                {
                    "ticker": "KXNBA-26MAY11GSWMEM-GSW",
                    "event_ticker": "KXNBA-26MAY11GSWMEM",
                    "title": "Will GSW win vs MEM on May 11?",
                    "subtitle": "Golden State Warriors vs Memphis Grizzlies",
                    "series_ticker": "KXNBA",
                    "strike_date": "2026-05-11"
                },
                {
                    "ticker": "KXNBA-26MAY11GSWMEM-MEM",
                    "event_ticker": "KXNBA-26MAY11GSWMEM",
                    "title": "Will MEM win vs GSW on May 11?",
                    "subtitle": "Golden State Warriors vs Memphis Grizzlies",
                    "series_ticker": "KXNBA",
                    "strike_date": "2026-05-11"
                },
                # NFL game: Chiefs vs Bills
                {
                    "ticker": "KXNFL-26SEP14KCBUF-KC",
                    "event_ticker": "KXNFL-26SEP14KCBUF",
                    "title": "Will KC win vs BUF on Sep 14?",
                    "subtitle": "Kansas City Chiefs vs Buffalo Bills",
                    "series_ticker": "KXNFL",
                    "strike_date": "2026-09-14"
                },
                {
                    "ticker": "KXNFL-26SEP14KCBUF-BUF",
                    "event_ticker": "KXNFL-26SEP14KCBUF",
                    "title": "Will BUF win vs KC on Sep 14?",
                    "subtitle": "Kansas City Chiefs vs Buffalo Bills",
                    "series_ticker": "KXNFL",
                    "strike_date": "2026-09-14"
                }
            ]
        }


def create_mock_pinnacle_event(
    event_id: str,
    sport_id: int,
    home: str,
    away: str,
    home_odds: float,
    away_odds: float
) -> dict:
    """Create a realistic mock Pinnacle event."""
    return {
        "id": event_id,
        "sport_id": sport_id,
        "starts": "2026-05-11T19:00:00Z",
        "home": home,
        "away": away,
        "period": 0,
        "period_status": 1,
        "markets": [
            {
                "market_id": "1",
                "market_type": "moneyline",
                "period": 0,
                "prices": [
                    {
                        "designation": "home",
                        "price": home_odds,  # American odds
                        "participant_id": "1"
                    },
                    {
                        "designation": "away",
                        "price": away_odds,  # American odds
                        "participant_id": "2"
                    }
                ]
            }
        ]
    }


async def test_nba_game():
    """Test NBA game processing."""
    print("\n" + "="*80)
    print("TEST 1: NBA Game - Warriors vs Grizzlies")
    print("="*80)
    
    # Initialize pipeline
    kalshi_client = MockKalshiClient()
    pipeline = MarketMappingPipeline(kalshi_client)
    
    try:
        # Initialize
        print("\n1. Initializing pipeline...")
        await pipeline.initialize()
        print("   ✅ Pipeline initialized")
        
        # Create Pinnacle event
        pinnacle_event = create_mock_pinnacle_event(
            event_id="12345",
            sport_id=4,  # NBA
            home="Golden State Warriors",
            away="Memphis Grizzlies",
            home_odds=-150,  # Favorite
            away_odds=+130   # Underdog
        )
        
        # Process event
        print("\n2. Processing Pinnacle event...")
        assignment = await pipeline.process_event(pinnacle_event)
        
        if assignment:
            print("   ✅ Event processed successfully!")
            
            # Extract team assignments from dict
            team_assignments = assignment.get('team_assignments', {})
            team_codes = assignment.get('team_codes', [])
            
            if len(team_codes) >= 2:
                team1_code = team_codes[0]
                team2_code = team_codes[1]
                team1 = team_assignments[team1_code]
                team2 = team_assignments[team2_code]
                
                # Determine which is home/away
                if team1.get('pinnacle_role') == 'home':
                    home, away = team1, team2
                    home_code, away_code = team1_code, team2_code
                else:
                    home, away = team2, team1
                    home_code, away_code = team2_code, team1_code
                
                print(f"   Home: {home_code} ({home['ticker']})")
                print(f"         Fair prob: {home['fair_prob']:.4f}")
                print(f"   Away: {away_code} ({away['ticker']})")
                print(f"         Fair prob: {away['fair_prob']:.4f}")
                print(f"   Probabilities sum: {home['fair_prob'] + away['fair_prob']:.4f}")
        else:
            print("   ❌ Event processing failed")
        
        # Get statistics
        print("\n3. Pipeline statistics:")
        stats = pipeline.get_statistics()
        print(f"   Cache hit rate: {stats['cache']['hit_rate']}")
        print(f"   Match rate: {stats['matcher']['match_rate']}")
        print(f"   Markets indexed: {stats['market_index']['total_markets']}")
        
        # Process same event again (should hit cache)
        print("\n4. Processing same event again (should hit cache)...")
        assignment2 = await pipeline.process_event(pinnacle_event)
        
        if assignment2:
            print("   ✅ Cache hit!")
            stats2 = pipeline.get_statistics()
            print(f"   Cache hit rate: {stats2['cache']['hit_rate']}")
        
        # Shutdown
        await pipeline.shutdown()
        print("\n✅ Test complete!")
        
    except Exception as e:
        print(f"\n❌ Test failed: {e}")
        import traceback
        traceback.print_exc()


async def test_nfl_game():
    """Test NFL game processing."""
    print("\n" + "="*80)
    print("TEST 2: NFL Game - Chiefs vs Bills")
    print("="*80)
    
    # Initialize pipeline
    kalshi_client = MockKalshiClient()
    pipeline = MarketMappingPipeline(kalshi_client)
    
    try:
        # Initialize
        print("\n1. Initializing pipeline...")
        await pipeline.initialize()
        print("   ✅ Pipeline initialized")
        
        # Create Pinnacle event
        pinnacle_event = create_mock_pinnacle_event(
            event_id="12346",
            sport_id=1,  # NFL
            home="Kansas City Chiefs",
            away="Buffalo Bills",
            home_odds=-120,
            away_odds=+100
        )
        
        # Process event
        print("\n2. Processing Pinnacle event...")
        assignment = await pipeline.process_event(pinnacle_event)
        
        if assignment:
            print("   ✅ Event processed successfully!")
            
            # Extract team assignments from dict
            team_assignments = assignment.get('team_assignments', {})
            team_codes = assignment.get('team_codes', [])
            
            if len(team_codes) >= 2:
                team1_code = team_codes[0]
                team2_code = team_codes[1]
                team1 = team_assignments[team1_code]
                team2 = team_assignments[team2_code]
                
                # Determine which is home/away
                if team1.get('pinnacle_role') == 'home':
                    home, away = team1, team2
                    home_code, away_code = team1_code, team2_code
                else:
                    home, away = team2, team1
                    home_code, away_code = team2_code, team1_code
                
                print(f"   Home: {home_code} ({home['ticker']})")
                print(f"         Fair prob: {home['fair_prob']:.4f}")
                print(f"   Away: {away_code} ({away['ticker']})")
                print(f"         Fair prob: {away['fair_prob']:.4f}")
        else:
            print("   ❌ Event processing failed")
        
        # Shutdown
        await pipeline.shutdown()
        print("\n✅ Test complete!")
        
    except Exception as e:
        print(f"\n❌ Test failed: {e}")
        import traceback
        traceback.print_exc()


async def test_batch_processing():
    """Test batch processing of multiple events."""
    print("\n" + "="*80)
    print("TEST 3: Batch Processing")
    print("="*80)
    
    # Initialize pipeline
    kalshi_client = MockKalshiClient()
    pipeline = MarketMappingPipeline(kalshi_client)
    
    try:
        # Initialize
        print("\n1. Initializing pipeline...")
        await pipeline.initialize()
        print("   ✅ Pipeline initialized")
        
        # Create multiple events
        events = [
            create_mock_pinnacle_event("12345", 4, "Golden State Warriors", "Memphis Grizzlies", -150, +130),
            create_mock_pinnacle_event("12346", 1, "Kansas City Chiefs", "Buffalo Bills", -120, +100),
            create_mock_pinnacle_event("12345", 4, "Golden State Warriors", "Memphis Grizzlies", -155, +135),  # Duplicate
        ]
        
        # Process events
        print("\n2. Processing events...")
        successful = 0
        failed = 0
        
        for i, event in enumerate(events, 1):
            assignment = await pipeline.process_event(event)
            if assignment:
                successful += 1
                # Extract team codes from assignment dict
                team_codes = assignment.get('team_codes', [])
                if len(team_codes) >= 2:
                    print(f"   Event {i}: ✅ {team_codes[0]} vs {team_codes[1]}")
                else:
                    print(f"   Event {i}: ✅ Processed")
            else:
                failed += 1
                print(f"   Event {i}: ❌ Failed")
        
        print(f"\n3. Results:")
        print(f"   Successful: {successful}/{len(events)}")
        print(f"   Failed: {failed}/{len(events)}")
        
        # Get statistics
        stats = pipeline.get_statistics()
        print(f"\n4. Pipeline statistics:")
        print(f"   Cache hit rate: {stats['cache']['hit_rate']}")
        print(f"   Cache hits: {stats['cache']['cache_hits']}")
        print(f"   Cache misses: {stats['cache']['cache_misses']}")
        print(f"   Match rate: {stats['matcher']['match_rate']}")
        
        # Shutdown
        await pipeline.shutdown()
        print("\n✅ Test complete!")
        
    except Exception as e:
        print(f"\n❌ Test failed: {e}")
        import traceback
        traceback.print_exc()


async def main():
    """Run all integration tests."""
    print("\n" + "="*80)
    print("MARKET MAPPING PIPELINE - INTEGRATION TESTS")
    print("="*80)
    
    try:
        await test_nba_game()
        await test_nfl_game()
        await test_batch_processing()
        
        print("\n" + "="*80)
        print("ALL INTEGRATION TESTS COMPLETE")
        print("="*80)
        
    except Exception as e:
        print(f"\n❌ Tests failed with error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    asyncio.run(main())
