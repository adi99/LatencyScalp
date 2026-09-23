"""Test Kalshi connection for the SSE-driven Pinnodds bot."""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from config import Config
from src.kalshi.async_client import KalshiAsyncClient, KalshiOrderbookManager
from src.storage.ledger import TransactionalLedger
from src.utils.logger import get_logger

logger = get_logger(__name__)


async def test_ledger_connection():
    """Initialize and read the mandatory durable ledger."""
    print("\n" + "=" * 60)
    print("Testing Transactional Ledger Connection")
    print("=" * 60)

    ledger = TransactionalLedger(Config.LEDGER_DATABASE_URL)
    try:
        await ledger.initialize()
        state = await ledger.load_runtime_state()
        print("Connected to transactional ledger")
        print(f"  Backend: {Config.LEDGER_DATABASE_URL.split(':', 1)[0]}")
        print(f"  Restored positions: {len(state['positions'])}")
        print(f"  Restored orders: {len(state['orders'])}")
        print(f"  Processed fills: {len(state['processed_fill_ids'])}")
        return True
    except Exception as e:
        print(f"Transactional ledger connection failed: {e}")
        return False
    finally:
        await ledger.close()


async def test_kalshi_connection():
    """Test Kalshi async SDK connection."""
    print("\n" + "=" * 60)
    print("Testing Kalshi Async SDK Connection")
    print("=" * 60)

    try:
        client = KalshiAsyncClient(
            base_url=Config.KALSHI_BASE_URL,
            key_id=Config.KALSHI_API_KEY_ID,
            private_key_path=Config.KALSHI_PRIVATE_KEY_PATH,
            orderbook_manager=KalshiOrderbookManager(),
        )

        await client.connect()
        balance = await client.get_balance()
        print("Connected to Kalshi via async SDK")
        print(f"  Balance: ${balance.get('balance', 0) / 100:.2f}")

        markets = await client.get_markets(limit=5)
        print(f"  Markets available: {len(markets.get('markets', []))}")

        await client.close()
        return True

    except Exception as e:
        print(f"Kalshi connection failed: {e}")
        import traceback
        traceback.print_exc()
        return False


async def main_async():
    """Run connection tests."""
    print("\n" + "=" * 60)
    print("KALSHI LATENCY BOT - CONNECTION TEST")
    print("=" * 60)

    errors = Config.validate()
    if errors:
        print("\nConfiguration errors:")
        for error in errors:
            print(f"  - {error}")
        print("\nPlease fix configuration errors before testing connections.")
        return 1

    print("Configuration valid")

    ledger_ok = await test_ledger_connection()
    if not ledger_ok:
        print("\nLedger is mandatory; skipping exchange connection test.")
        kalshi_ok = False
    else:
        kalshi_ok = await test_kalshi_connection()

    print("\n" + "=" * 60)
    print("CONNECTION TEST SUMMARY")
    print("=" * 60)
    return 0 if ledger_ok and kalshi_ok else 1
    print(f"Transactional ledger: {'Connected' if ledger_ok else 'Failed'}")
    print(f"Kalshi Async SDK: {'Connected' if kalshi_ok else 'Failed'}")
    print("Pinnodds: SSE stream; tested during bot startup")

    if ledger_ok and kalshi_ok:
        print("\nLedger and Kalshi connections succeeded. Ready to run the bot.")
        print("  Note: Using official kalshi-python-async SDK")
    else:
        print("\nConnection checks failed. Review the ledger URL and API keys.")

    print("=" * 60)


def main():
    """Entry point."""
    return asyncio.run(main_async())


if __name__ == "__main__":
    sys.exit(main())
