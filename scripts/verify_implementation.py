"""
Quick verification script to check if all implementations are ready.

Runs fast checks without connecting to APIs.
"""

import asyncio
import sys
from pathlib import Path

# Windows may otherwise select a legacy console encoding that cannot render
# this script's status markers.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

# Add parent directory to path
PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))


def check_imports():
    """Verify all imports work."""
    print("Checking imports...")
    
    try:
        from config import Config
        print("  ✅ config.py")
    except Exception as e:
        print(f"  ❌ config.py: {e}")
        return False
    
    try:
        from src.matching.market_index import KalshiMarketIndex, SUPPORTED_SERIES
        print(f"  ✅ market_index.py ({len(SUPPORTED_SERIES)} series)")
    except Exception as e:
        print(f"  ❌ market_index.py: {e}")
        return False
    
    try:
        from src.matching.normalizer import PinnacleNormalizer
        from src.matching.sports import PINNODDS_SPORTSMELD_SPORTS
        print(f"  ✅ normalizer.py ({len(PINNODDS_SPORTSMELD_SPORTS)} sport IDs)")
    except Exception as e:
        print(f"  ❌ normalizer.py: {e}")
        return False
    
    try:
        from src.matching.ticker_utils import extract_ticker_suffix
        print("  ✅ ticker_utils.py")
    except Exception as e:
        print(f"  ❌ ticker_utils.py: {e}")
        return False
    
    try:
        from src.matching.pipeline import MarketMappingPipeline
        from src.matching.sportsmeld_matcher import SportsMeldMatcher
        print("  ✅ pipeline.py, sportsmeld_matcher.py")
    except Exception as e:
        print(f"  ❌ pipeline.py: {e}")
        return False

    try:
        from src.storage.ledger import TransactionalLedger
        print("  ✅ transactional ledger")
    except Exception as e:
        print(f"  ❌ transactional ledger: {e}")
        return False
    
    return True


def check_config():
    """Verify configuration."""
    print("\nChecking configuration...")
    
    try:
        from config import Config
        
        # Check for fee coefficients
        if hasattr(Config, 'KALSHI_FEE_COEFFICIENT'):
            print(f"  ✅ KALSHI_FEE_COEFFICIENT = {Config.KALSHI_FEE_COEFFICIENT}")
        else:
            print("  ❌ KALSHI_FEE_COEFFICIENT missing")
            return False
        
        if hasattr(Config, 'KALSHI_MAKER_FEE_COEFFICIENT'):
            print(f"  ✅ KALSHI_MAKER_FEE_COEFFICIENT = {Config.KALSHI_MAKER_FEE_COEFFICIENT}")
        else:
            print("  ❌ KALSHI_MAKER_FEE_COEFFICIENT missing")
            return False
        
        # Check other critical configs
        if hasattr(Config, 'KALSHI_API_KEY_ID'):
            print(f"  ✅ KALSHI_API_KEY_ID configured")
        else:
            print("  ⚠️  KALSHI_API_KEY_ID not set (expected for testing)")
        
        if hasattr(Config, 'PINNODDS_API_KEY'):
            print(f"  ✅ PINNODDS_API_KEY configured")
        else:
            print("  ⚠️  PINNODDS_API_KEY not set (expected for testing)")

        if Config.LEDGER_DATABASE_URL.startswith("sqlite+aiosqlite:///"):
            backend = Config.LEDGER_DATABASE_URL.split(":", 1)[0]
            print(f"  ✅ LEDGER_DATABASE_URL uses {backend}")
        else:
            print("  ❌ LEDGER_DATABASE_URL must use SQLite")
            return False
        
        return True
        
    except Exception as e:
        print(f"  ❌ Error: {e}")
        return False


def check_files():
    """Verify all required files exist."""
    print("\nChecking files...")
    
    required_files = [
        "config.py",
        "main.py",
        "src/matching/market_index.py",
        "src/matching/normalizer.py",
        "src/matching/ticker_utils.py",
        "src/matching/pipeline.py",
        "src/matching/sports.py",
        "src/matching/sportsmeld_client.py",
        "src/matching/sportsmeld_matcher.py",
        "src/storage/ledger.py",
        "scripts/check_sports_expansion.py",
        "tests/test_transactional_ledger.py",
    ]
    
    all_exist = True
    for file_path in required_files:
        path = PROJECT_ROOT / file_path
        if path.exists():
            print(f"  ✅ {file_path}")
        else:
            print(f"  ❌ {file_path} missing")
            all_exist = False
    
    return all_exist


async def _check_ledger_async(database_url: str) -> bool:
    """Create, read, and close an isolated ledger database."""
    from src.storage.ledger import TransactionalLedger

    ledger = TransactionalLedger(database_url)
    try:
        await ledger.initialize()
        state = await ledger.load_runtime_state()
        required_keys = {
            "positions", "reservations", "orders", "daily",
            "processed_fill_ids",
        }
        missing = required_keys.difference(state)
        if missing:
            print(f"  ❌ Ledger state is missing keys: {sorted(missing)}")
            return False
        print("  ✅ Schema initialization and state load")
        return True
    finally:
        await ledger.close()


def check_ledger():
    """Verify the mandatory transactional ledger without touching live data."""
    print("\nChecking transactional ledger...")

    try:
        return asyncio.run(_check_ledger_async("sqlite+aiosqlite:///:memory:"))
    except Exception as e:
        print(f"  ❌ Ledger verification failed: {e}")
        return False


def check_documentation():
    """Verify documentation files exist."""
    print("\nChecking documentation...")
    
    doc_files = [
        "README.md",
        "docs/CONFIGURATION.md",
        "docs/STRATEGY.md",
        "docs/POLYMARKET.md",
        "docs/RELIABILITY.md",
        "docs/TESTING.md",
        "DEPLOYMENT.md",
        "dashboard/OPERATIONS.md",
    ]
    
    all_exist = True
    for file_path in doc_files:
        path = PROJECT_ROOT / file_path
        if path.exists():
            print(f"  ✅ {file_path}")
        else:
            print(f"  ❌ {file_path} missing")
            all_exist = False

    return all_exist


def check_ticker_utils():
    """Test ticker utility functions."""
    print("\nTesting ticker utilities...")
    
    try:
        from src.matching.ticker_utils import (
            extract_ticker_suffix,
            parse_game_date_from_event_ticker,
        )
        
        suffix = extract_ticker_suffix("KXNBAGAME-26MAY11GSWMEM-GSW")
        if suffix == "GSW":
            print("  ✅ extract_ticker_suffix works")
        else:
            print(f"  ❌ extract_ticker_suffix returned '{suffix}', expected 'GSW'")
            return False
        
        game_date = parse_game_date_from_event_ticker("KXNBAGAME-26MAY11GSWMEM")
        if game_date == "2026-05-11":
            print("  ✅ parse_game_date_from_event_ticker works")
        else:
            print(f"  ❌ parse_game_date_from_event_ticker returned '{game_date}'")
            return False
        
        return True
        
    except Exception as e:
        print(f"  ❌ Error: {e}")
        return False


def main():
    """Run all checks."""
    print("=" * 80)
    print("IMPLEMENTATION VERIFICATION")
    print("=" * 80)
    print()
    
    checks = [
        ("Imports", check_imports),
        ("Configuration", check_config),
        ("Files", check_files),
        ("Transactional Ledger", check_ledger),
        ("Documentation", check_documentation),
        ("Ticker Utilities", check_ticker_utils),
    ]
    
    results = []
    for name, check_func in checks:
        result = check_func()
        results.append((name, result))
        print()
    
    # Summary
    print("=" * 80)
    print("VERIFICATION SUMMARY")
    print("=" * 80)
    print()
    
    all_passed = True
    for name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{status:10s} {name}")
        if not result:
            all_passed = False
    
    print()
    print("=" * 80)
    
    if all_passed:
        print("✅ ALL CHECKS PASSED")
        print()
        print("Your implementation and transactional ledger are ready for testing!")
        print()
        print("Next steps:")
        print("1. Run: python scripts/check_sports_expansion.py")
        print("2. Review test output")
        print("3. Confirm LEDGER_DATABASE_URL points to durable storage")
        print("4. Select shadow mode explicitly in the dashboard before starting the engine")
        print()
        return 0
    else:
        print("❌ SOME CHECKS FAILED")
        print()
        print("Please fix the issues above before proceeding.")
        print()
        return 1


if __name__ == "__main__":
    sys.exit(main())

