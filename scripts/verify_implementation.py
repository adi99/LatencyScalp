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
sys.path.insert(0, str(Path(__file__).parent.parent))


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
        from src.matching.normalizer import PinnacleNormalizer, load_sport_mappings
        sport_mappings = load_sport_mappings()
        print(f"  ✅ normalizer.py ({len(sport_mappings)} sport IDs)")
    except Exception as e:
        print(f"  ❌ normalizer.py: {e}")
        return False
    
    try:
        from src.matching.ticker_utils import (
            extract_team_codes_from_event_ticker,
            extract_ticker_suffix,
            validate_team_codes
        )
        print("  ✅ ticker_utils.py")
    except Exception as e:
        print(f"  ❌ ticker_utils.py: {e}")
        return False
    
    try:
        from src.matching.pipeline import MarketMappingPipeline
        print("  ✅ pipeline.py")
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

        if Config.LEDGER_DATABASE_URL.startswith((
            "postgresql+asyncpg://", "sqlite+aiosqlite:///"
        )):
            backend = Config.LEDGER_DATABASE_URL.split(":", 1)[0]
            print(f"  ✅ LEDGER_DATABASE_URL uses {backend}")
        else:
            print("  ❌ LEDGER_DATABASE_URL must use PostgreSQL or SQLite")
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
        "src/matching/cache_manager.py",
        "src/matching/side_assigner.py",
        "src/storage/ledger.py",
        "scripts/test_sports_expansion.py",
        "tests/test_transactional_ledger.py",
    ]
    
    all_exist = True
    for file_path in required_files:
        path = Path(file_path)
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
        "GETTING_STARTED.md",
        "SETUP_GUIDE.md",
        "RUN_BOT_GUIDE.md",
        "KALSHI_COMPLIANCE.md",
    ]
    
    all_exist = True
    for file_path in doc_files:
        path = Path(file_path)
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
            extract_team_codes_from_event_ticker,
            extract_ticker_suffix,
            validate_team_codes
        )
        
        # Test extract_ticker_suffix
        suffix = extract_ticker_suffix("KXNBA-26MAY11GSWMEM-GSW")
        if suffix == "GSW":
            print("  ✅ extract_ticker_suffix works")
        else:
            print(f"  ❌ extract_ticker_suffix returned '{suffix}', expected 'GSW'")
            return False
        
        # Test extract_team_codes_from_event_ticker
        result = extract_team_codes_from_event_ticker(
            "KXNBA-26MAY11GSWMEM",
            ["KXNBA-26MAY11GSWMEM-GSW", "KXNBA-26MAY11GSWMEM-MEM"]
        )
        if result.away_code == "GSW" and result.home_code == "MEM":
            print("  ✅ extract_team_codes_from_event_ticker works")
        else:
            print(
                "  ❌ extract_team_codes returned "
                f"({result.away_code}, {result.home_code}), expected (GSW, MEM)"
            )
            return False
        
        # Test validate_team_codes
        if validate_team_codes("GSW", "MEM"):
            print("  ✅ validate_team_codes works")
        else:
            print("  ❌ validate_team_codes failed for valid codes")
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
        print("1. Run: python scripts/test_sports_expansion.py")
        print("2. Review test output")
        print("3. Confirm LEDGER_DATABASE_URL points to durable storage")
        print("4. Start 24-hour dry-run: python main.py")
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

