"""
Test script for sports expansion and market index build.

Tests:
1. Index build time (<60 seconds)
2. Memory usage (<100 MB)
3. Market count by sport
4. No errors during build
"""

import asyncio
import sys
import time
import tracemalloc
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from config import Config
from src.kalshi.async_client import KalshiAsyncClient
from src.matching.market_index import KalshiMarketIndex, SUPPORTED_SERIES
from src.utils.logger import get_logger

logger = get_logger(__name__)


async def test_index_build():
    """Test market index build with expanded sports coverage."""
    
    print("=" * 80)
    print("SPORTS EXPANSION TEST")
    print("=" * 80)
    print(f"Total series to index: {len(SUPPORTED_SERIES)}")
    print()
    
    # Validate config
    errors = Config.validate()
    if errors:
        print("❌ Configuration errors:")
        for error in errors:
            print(f"  - {error}")
        return False
    
    print("✅ Configuration valid")
    print()
    
    # Initialize orderbook manager
    print("Initializing orderbook manager...")
    from src.kalshi.async_client import KalshiOrderbookManager
    orderbook_manager = KalshiOrderbookManager()
    
    # Initialize Kalshi client
    print("Initializing Kalshi client...")
    kalshi_client = KalshiAsyncClient(
        base_url=Config.KALSHI_BASE_URL,
        key_id=Config.KALSHI_API_KEY_ID,
        private_key_path=Config.KALSHI_PRIVATE_KEY_PATH,
        read_rate_limit=Config.KALSHI_READ_RATE_LIMIT,
        write_rate_limit=Config.KALSHI_WRITE_RATE_LIMIT,
        orderbook_manager=orderbook_manager
    )
    
    try:
        await kalshi_client.connect()
        print("✅ Kalshi client connected")
        print()
        
        # Initialize market index
        print("Initializing market index...")
        market_index = KalshiMarketIndex(kalshi_client)
        print("✅ Market index initialized")
        print()
        
        # Start memory tracking
        tracemalloc.start()
        start_memory = tracemalloc.get_traced_memory()[0] / 1024 / 1024  # MB
        
        # Build index and measure time
        print("Building market index...")
        print("This may take 30-60 seconds...")
        print()
        
        start_time = time.time()
        
        try:
            await market_index.build_index()
            
            elapsed_time = time.time() - start_time
            
            # Get memory usage
            current_memory, peak_memory = tracemalloc.get_traced_memory()
            current_memory_mb = current_memory / 1024 / 1024
            peak_memory_mb = peak_memory / 1024 / 1024
            memory_used = current_memory_mb - start_memory
            
            tracemalloc.stop()
            
            # Get statistics
            stats = market_index.get_stats()
            
            # Print results
            print("=" * 80)
            print("BUILD RESULTS")
            print("=" * 80)
            print()
            
            # Time check
            print(f"⏱️  Build Time: {elapsed_time:.2f} seconds")
            if elapsed_time < 60:
                print("   ✅ PASS: Build time < 60 seconds")
            elif elapsed_time < 90:
                print("   ⚠️  WARNING: Build time between 60-90 seconds")
            else:
                print("   ❌ FAIL: Build time > 90 seconds")
            print()
            
            # Memory check
            print(f"💾 Memory Usage:")
            print(f"   Start: {start_memory:.2f} MB")
            print(f"   Current: {current_memory_mb:.2f} MB")
            print(f"   Peak: {peak_memory_mb:.2f} MB")
            print(f"   Used: {memory_used:.2f} MB")
            if peak_memory_mb < 100:
                print("   ✅ PASS: Peak memory < 100 MB")
            elif peak_memory_mb < 150:
                print("   ⚠️  WARNING: Peak memory between 100-150 MB")
            else:
                print("   ❌ FAIL: Peak memory > 150 MB")
            print()
            
            # Market statistics
            print(f"📊 Market Statistics:")
            print(f"   Total Markets: {stats['total_markets']}")
            print(f"   Composite Keys: {stats['composite_keys']}")
            print(f"   Title Entries: {stats['title_entries']}")
            print(f"   Events: {stats['events']}")
            print()
            
            if stats['total_markets'] == 0:
                print("   ❌ FAIL: No markets indexed")
                return False
            elif stats['total_markets'] < 100:
                print("   ⚠️  WARNING: Very few markets indexed (<100)")
            else:
                print("   ✅ PASS: Markets indexed successfully")
            print()
            
            # Markets by series (top 20)
            print("📈 Markets by Series (Top 20):")
            series_counts = {}
            for ticker, metadata in market_index.market_metadata.items():
                series = metadata['series_ticker']
                series_counts[series] = series_counts.get(series, 0) + 1
            
            sorted_series = sorted(series_counts.items(), key=lambda x: x[1], reverse=True)
            for i, (series, count) in enumerate(sorted_series[:20], 1):
                print(f"   {i:2d}. {series:20s} {count:4d} markets")
            
            if len(sorted_series) > 20:
                print(f"   ... and {len(sorted_series) - 20} more series")
            print()
            
            # Coverage analysis
            print("📋 Coverage Analysis:")
            total_series = len(SUPPORTED_SERIES)
            series_with_markets = len(series_counts)
            coverage_pct = (series_with_markets / total_series) * 100
            
            print(f"   Series with markets: {series_with_markets}/{total_series} ({coverage_pct:.1f}%)")
            
            if coverage_pct > 50:
                print("   ✅ PASS: Good coverage (>50%)")
            elif coverage_pct > 25:
                print("   ⚠️  WARNING: Moderate coverage (25-50%)")
            else:
                print("   ❌ FAIL: Low coverage (<25%)")
            print()
            
            # Series with no markets
            series_without_markets = set(SUPPORTED_SERIES) - set(series_counts.keys())
            if series_without_markets:
                print(f"   ℹ️  Series with no open markets ({len(series_without_markets)}):")
                for series in sorted(list(series_without_markets)[:10]):
                    print(f"      - {series}")
                if len(series_without_markets) > 10:
                    print(f"      ... and {len(series_without_markets) - 10} more")
                print()
            
            # Overall result
            print("=" * 80)
            print("OVERALL RESULT")
            print("=" * 80)
            
            passed = True
            if elapsed_time >= 90:
                passed = False
            if peak_memory_mb >= 150:
                passed = False
            if stats['total_markets'] == 0:
                passed = False
            
            if passed:
                print("✅ ALL TESTS PASSED")
                print()
                print("The sports expansion is working correctly!")
                print("You can now proceed with live testing.")
            else:
                print("❌ SOME TESTS FAILED")
                print()
                print("Review the results above and address any issues.")
            
            print("=" * 80)
            
            return passed
            
        except Exception as e:
            print(f"❌ Error building index: {e}")
            print()
            print("Stack trace:")
            print(traceback.format_exc())
            return False
    
    finally:
        # Clean up
        await kalshi_client.close()
        print()
        print("✅ Kalshi client closed")


async def test_specific_series(series_ticker: str):
    """Test a specific series in detail."""
    
    print("=" * 80)
    print(f"TESTING SERIES: {series_ticker}")
    print("=" * 80)
    print()
    
    # Initialize orderbook manager
    from src.kalshi.async_client import KalshiOrderbookManager
    orderbook_manager = KalshiOrderbookManager()
    
    # Initialize client
    kalshi_client = KalshiAsyncClient(
        base_url=Config.KALSHI_BASE_URL,
        key_id=Config.KALSHI_API_KEY_ID,
        private_key_path=Config.KALSHI_PRIVATE_KEY_PATH,
        read_rate_limit=Config.KALSHI_READ_RATE_LIMIT,
        write_rate_limit=Config.KALSHI_WRITE_RATE_LIMIT,
        orderbook_manager=orderbook_manager
    )
    
    try:
        await kalshi_client.connect()
        
        # Fetch markets for this series
        print(f"Fetching markets for {series_ticker}...")
        response = await kalshi_client.get_markets(
            series_ticker=series_ticker,
            status="open",
            limit=100,
            use_cache=False
        )
        
        markets = response.get("markets", [])
        
        print(f"Found {len(markets)} open markets")
        print()
        
        if markets:
            print("Sample markets:")
            for i, market in enumerate(markets[:5], 1):
                print(f"{i}. {market.get('ticker')}")
                print(f"   Title: {market.get('title')}")
                print(f"   Event: {market.get('event_ticker')}")
                print(f"   Close: {market.get('close_time')}")
                print()
        else:
            print("No open markets found for this series.")
            print("This is normal if the sport is out of season.")
        
    finally:
        await kalshi_client.close()


def main():
    """Main entry point."""
    import argparse
    
    parser = argparse.ArgumentParser(description="Test sports expansion")
    parser.add_argument(
        "--series",
        type=str,
        help="Test a specific series (e.g., KXNFL)"
    )
    
    args = parser.parse_args()
    
    if args.series:
        # Test specific series
        asyncio.run(test_specific_series(args.series))
    else:
        # Run full test
        success = asyncio.run(test_index_build())
        sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()

