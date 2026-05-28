"""
Test script for Stage 1: Kalshi Market Index

This script tests the market index building and lookup operations.
Run this to verify Stage 1 is working correctly.
"""

import asyncio
import sys
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from src.kalshi.async_client import KalshiAsyncClient, KalshiOrderbookManager
from src.matching import KalshiMarketIndex
from src.utils.logger import get_logger
from config import Config

logger = get_logger(__name__)


async def test_market_index():
    """Test the market index building and lookup operations."""
    
    logger.info("=" * 60)
    logger.info("Testing Stage 1: Kalshi Market Index")
    logger.info("=" * 60)
    
    # Initialize orderbook manager
    logger.info("\n1. Initializing orderbook manager...")
    orderbook_manager = KalshiOrderbookManager()
    
    # Initialize Kalshi client
    logger.info("\n2. Initializing Kalshi client...")
    kalshi_client = KalshiAsyncClient(
        base_url=Config.KALSHI_BASE_URL,
        key_id=Config.KALSHI_API_KEY_ID,
        private_key_path=Config.KALSHI_PRIVATE_KEY_PATH,
        orderbook_manager=orderbook_manager
    )
    
    try:
        await kalshi_client.connect()
        logger.info("✓ Connected to Kalshi")
        
        # Create market index
        logger.info("\n3. Creating market index...")
        market_index = KalshiMarketIndex(kalshi_client)
        
        # Build index
        logger.info("\n3. Building market index (this takes ~30 seconds)...")
        await market_index.build_index()
        
        # Get statistics
        stats = market_index.get_stats()
        logger.info("\n4. Index Statistics:")
        logger.info(f"   Total markets: {stats['total_markets']}")
        logger.info(f"   Composite keys: {stats['composite_keys']}")
        logger.info(f"   Title entries: {stats['title_entries']}")
        logger.info(f"   Events: {stats['events']}")
        logger.info(f"   Last refresh: {stats['last_refresh']}")
        
        # Test Lookup A: Composite key lookup
        logger.info("\n5. Testing Lookup A (Composite Key)...")
        
        # Try a few common team combinations
        test_cases = [
            ("KXNBA", "GSW", "LAL", "2026-05-11"),
            ("KXNBA", "BOS", "MIA", "2026-05-11"),
            ("KXNFL", "KC", "BUF", "2026-05-11"),
        ]
        
        for series, home, away, date in test_cases:
            tickers = market_index.lookup_by_composite_key(series, home, away, date)
            if tickers:
                logger.info(f"   ✓ Found {len(tickers)} markets for {series} {home} vs {away}")
                for ticker in tickers[:2]:  # Show first 2
                    logger.info(f"     - {ticker}")
            else:
                logger.info(f"   ✗ No markets found for {series} {home} vs {away} (may not exist today)")
        
        # Test Lookup B: Title list
        logger.info("\n6. Testing Lookup B (Title List)...")
        title_list = market_index.get_title_list()
        logger.info(f"   Title list has {len(title_list)} entries")
        
        if title_list:
            # Show a few examples
            logger.info("   Sample titles:")
            for title, ticker in title_list[:3]:
                logger.info(f"     - {title[:60]}... → {ticker}")
        
        # Test Lookup C: Event lookup
        logger.info("\n7. Testing Lookup C (Event Lookup)...")
        
        # Get first event from metadata
        if market_index.market_metadata:
            sample_ticker = next(iter(market_index.market_metadata.keys()))
            metadata = market_index.get_market_metadata(sample_ticker)
            event_ticker = metadata['event_ticker']
            
            markets = market_index.lookup_by_event_ticker(event_ticker)
            logger.info(f"   Event {event_ticker} has {len(markets)} markets:")
            for ticker in markets:
                logger.info(f"     - {ticker}")
        
        # Test staleness guard
        logger.info("\n8. Testing Staleness Guard...")
        if market_index.market_metadata:
            sample_ticker = next(iter(market_index.market_metadata.keys()))
            
            try:
                is_closing = market_index.is_market_closing_soon(sample_ticker, buffer_seconds=60)
                metadata = market_index.get_market_metadata(sample_ticker)
                
                logger.info(f"   Market: {sample_ticker}")
                logger.info(f"   Close time: {metadata['close_time_utc']}")
                logger.info(f"   Closing soon? {is_closing}")
            except ValueError as e:
                logger.info(f"   ✓ Staleness guard correctly raises exception: {e}")
            
            # Test with non-existent ticker
            try:
                is_closing = market_index.is_market_closing_soon("FAKE-TICKER-123")
                logger.error(f"   ✗ Should have raised ValueError for unknown ticker")
            except ValueError as e:
                logger.info(f"   ✓ Unknown ticker correctly raises exception")
        
        # Test pagination handling
        logger.info("\n9. Testing Pagination Handling...")
        series_with_most_markets = None
        max_markets = 0
        
        for series in market_index.SUPPORTED_SERIES[:10]:  # Check first 10 series
            count = sum(1 for m in market_index.market_metadata.values() 
                       if m['series_ticker'] == series)
            if count > max_markets:
                max_markets = count
                series_with_most_markets = series
        
        if series_with_most_markets:
            logger.info(f"   Series with most markets: {series_with_most_markets} ({max_markets} markets)")
            if max_markets > 1000:
                logger.info(f"   ✓ Pagination working: indexed {max_markets} markets (>1000 limit)")
            else:
                logger.info(f"   Note: No series exceeded 1000 markets in this test")
        
        # Test metadata retrieval
        logger.info("\n10. Testing Metadata Retrieval...")
        if market_index.market_metadata:
            sample_ticker = next(iter(market_index.market_metadata.keys()))
            metadata = market_index.get_market_metadata(sample_ticker)
            
            logger.info(f"   Ticker: {sample_ticker}")
            logger.info(f"   Title: {metadata['title']}")
            logger.info(f"   Event: {metadata['event_ticker']}")
            logger.info(f"   Series: {metadata['series_ticker']}")
            logger.info(f"   Game date (ET): {metadata['game_date_et']}")
            logger.info(f"   Close time (UTC): {metadata['close_time_utc']}")
        
        logger.info("\n" + "=" * 60)
        logger.info("✓ Stage 1 Test Complete!")
        logger.info("=" * 60)
        
        # Show summary
        logger.info("\nSummary:")
        logger.info(f"  - Indexed {stats['total_markets']} markets across {len(market_index.event_lookup)} events")
        logger.info(f"  - Composite key index: {stats['composite_keys']} entries (Tier 1 fast path)")
        logger.info(f"  - Title list: {stats['title_entries']} entries (Tier 2 fuzzy matching)")
        logger.info(f"  - Event grouping: {stats['events']} events (Lookup C)")
        
        # Show detailed metrics
        logger.info("\n" + "=" * 60)
        logger.info("DETAILED METRICS")
        logger.info("=" * 60)
        
        metrics = market_index.get_metrics()
        logger.info(f"\nBuild Performance:")
        logger.info(f"  Last Build: {metrics['last_build_duration_seconds']:.2f}s")
        logger.info(f"  Average: {metrics['avg_build_duration_seconds']:.2f}s")
        logger.info(f"  Min: {metrics['min_build_duration_seconds']:.2f}s")
        logger.info(f"  Max: {metrics['max_build_duration_seconds']:.2f}s")
        
        logger.info(f"\nData Quality:")
        logger.info(f"  Invalid Markets Filtered: {metrics['invalid_markets_filtered']}")
        logger.info(f"  Series with Zero Markets: {len(metrics['series_with_zero_markets'])}")
        
        # Get series report
        series_report = market_index.get_series_report()
        logger.info(f"\nSeries Analysis:")
        logger.info(f"  Total Series: {series_report['total_series']}")
        logger.info(f"  Series with Markets: {series_report['series_with_markets']}")
        logger.info(f"  Series with Zero Markets: {series_report['series_with_zero_markets']}")
        
        if series_report['series_with_zero_markets'] > 0:
            logger.info(f"\n  Optimization Opportunity:")
            logger.info(f"    Remove {series_report['series_with_zero_markets']} unused series")
            logger.info(f"    Estimated time savings: {series_report['recommendations']['potential_time_savings_seconds']:.1f}s per build")
        
        logger.info(f"\n  Top 5 Series by Market Count:")
        for item in series_report['top_10_series'][:5]:
            logger.info(f"    {item['series']}: {item['markets']} markets ({item['percentage']:.1f}%)")
        
        logger.info("\nNext steps:")
        logger.info("  - Implement Stage 2: Pinnacle event normalization")
        logger.info("  - Implement Stage 3: Three-tier matching cascade")
        logger.info("  - Implement Stage 4: YES/NO side assignment")
        logger.info("  - Implement Stage 5: Caching and maintenance")
        logger.info(f"  - Consider removing {series_report['series_with_zero_markets']} unused series")
        
    except Exception as e:
        logger.error(f"Test failed: {e}", exc_info=True)
        raise
    
    finally:
        # Cleanup
        await kalshi_client.close()
        logger.info("\n✓ Cleaned up resources")


if __name__ == "__main__":
    asyncio.run(test_market_index())
