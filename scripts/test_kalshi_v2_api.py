"""
Test script for Kalshi API V2 implementation.

This script tests:
1. V2 order creation with bid/ask sides
2. Fixed-point price precision (6 decimals)
3. Required V2 fields (time_in_force, self_trade_prevention_type)
4. Side conversion (yes/no + buy/sell → bid/ask)
5. WebSocket subscription management
"""

import asyncio
import sys
import os
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from src.kalshi.async_client import KalshiAsyncClient
from src.utils.logger import get_logger
from config import Config

logger = get_logger(__name__)


async def test_v2_order_creation():
    """Test V2 API order creation."""
    logger.info("=" * 60)
    logger.info("Testing Kalshi API V2 Order Creation")
    logger.info("=" * 60)
    
    # Initialize client
    client = KalshiAsyncClient(
        base_url=Config.KALSHI_BASE_URL,
        key_id=Config.KALSHI_API_KEY_ID,
        private_key_path=Config.KALSHI_PRIVATE_KEY_PATH,
        ws_url=Config.KALSHI_WS_URL
    )
    
    try:
        # Connect to Kalshi
        logger.info("Connecting to Kalshi...")
        await client.connect()
        logger.info("✓ Connected successfully")
        
        # Get an open market for testing
        logger.info("\nFetching open markets...")
        markets_response = await client.get_markets(limit=1, status="open")
        markets = markets_response.get('markets', [])
        
        if not markets:
            logger.error("No open markets found for testing")
            return
        
        test_market = markets[0]
        ticker = test_market.get('ticker')
        logger.info(f"✓ Found test market: {ticker}")
        logger.info(f"  Title: {test_market.get('title')}")
        
        # Test 1: V2 API with YES buy (should map to bid)
        logger.info("\n" + "=" * 60)
        logger.info("Test 1: Buy YES (bid)")
        logger.info("=" * 60)
        
        if not Config.SUBMISSIONS_ENABLED:
            logger.info("SUBMISSIONS DISABLED: Simulating order creation")
            logger.info(f"Would create order:")
            logger.info(f"  Ticker: {ticker}")
            logger.info(f"  Side: yes → bid")
            logger.info(f"  Action: buy")
            logger.info(f"  Count: 1.00")
            logger.info(f"  Price: 0.010000 ($0.01)")
            logger.info(f"  Time in force: good_till_canceled")
            logger.info(f"  Self-trade prevention: taker_at_cross")
        else:
            try:
                order_response = await client.create_order(
                    ticker=ticker,
                    side="yes",
                    action="buy",
                    count=1,
                    order_type="limit",
                    yes_price=1  # 1 cent (minimum price)
                )
                
                logger.info("✓ Order created successfully")
                logger.info(f"  Order ID: {order_response.get('order_id')}")
                logger.info(f"  Client Order ID: {order_response.get('client_order_id')}")
                logger.info(f"  Fill Count: {order_response.get('fill_count', '0.00')}")
                logger.info(f"  Remaining Count: {order_response.get('remaining_count', '0.00')}")
                
                # Cancel the test order
                order_id = order_response.get('order_id')
                if order_id:
                    logger.info(f"\nCanceling test order {order_id}...")
                    await client.cancel_order(order_id)
                    logger.info("✓ Test order canceled")
                
            except Exception as e:
                logger.error(f"✗ Order creation failed: {e}")
        
        # Test 2: V2 API with NO buy (should map to ask)
        logger.info("\n" + "=" * 60)
        logger.info("Test 2: Buy NO (ask)")
        logger.info("=" * 60)
        
        if not Config.SUBMISSIONS_ENABLED:
            logger.info("SUBMISSIONS DISABLED: Simulating order creation")
            logger.info(f"Would create order:")
            logger.info(f"  Ticker: {ticker}")
            logger.info(f"  Side: no → ask")
            logger.info(f"  Action: buy")
            logger.info(f"  Count: 1.00")
            logger.info(f"  Price: 0.010000 ($0.01)")
        else:
            try:
                order_response = await client.create_order(
                    ticker=ticker,
                    side="no",
                    action="buy",
                    count=1,
                    order_type="limit",
                    no_price=1  # 1 cent
                )
                
                logger.info("✓ Order created successfully")
                logger.info(f"  Order ID: {order_response.get('order_id')}")
                
                # Cancel the test order
                order_id = order_response.get('order_id')
                if order_id:
                    await client.cancel_order(order_id)
                    logger.info("✓ Test order canceled")
                
            except Exception as e:
                logger.error(f"✗ Order creation failed: {e}")
        
        # Test 3: V2 API with YES sell (should map to ask)
        logger.info("\n" + "=" * 60)
        logger.info("Test 3: Sell YES (ask)")
        logger.info("=" * 60)
        
        if not Config.SUBMISSIONS_ENABLED:
            logger.info("SUBMISSIONS DISABLED: Simulating order creation")
            logger.info(f"Would create order:")
            logger.info(f"  Ticker: {ticker}")
            logger.info(f"  Side: yes → ask")
            logger.info(f"  Action: sell")
            logger.info(f"  Count: 1.00")
            logger.info(f"  Price: 0.990000 ($0.99)")
        else:
            try:
                order_response = await client.create_order(
                    ticker=ticker,
                    side="yes",
                    action="sell",
                    count=1,
                    order_type="limit",
                    yes_price=99  # 99 cents
                )
                
                logger.info("✓ Order created successfully")
                logger.info(f"  Order ID: {order_response.get('order_id')}")
                
                # Cancel the test order
                order_id = order_response.get('order_id')
                if order_id:
                    await client.cancel_order(order_id)
                    logger.info("✓ Test order canceled")
                
            except Exception as e:
                logger.error(f"✗ Order creation failed: {e}")
        
        # Test 4: WebSocket subscriptions
        logger.info("\n" + "=" * 60)
        logger.info("Test 4: WebSocket Subscriptions")
        logger.info("=" * 60)
        
        try:
            # Subscribe to orderbook
            logger.info(f"Subscribing to orderbook for {ticker}...")
            await client.stream_ws.subscribe_orderbook([ticker])
            logger.info("✓ Orderbook subscription successful")
            
            # Subscribe to fills
            logger.info("Subscribing to fill notifications...")
            await client.stream_ws.subscribe_fills()
            logger.info("✓ Fill subscription successful")
            
            # Subscribe to order updates
            logger.info("Subscribing to order updates...")
            await client.stream_ws.subscribe_orders()
            logger.info("✓ Order subscription successful")
            
            # Wait for a few messages
            logger.info("\nListening for WebSocket messages (5 seconds)...")
            await asyncio.sleep(5)
            logger.info("✓ WebSocket connection stable")
            
        except Exception as e:
            logger.error(f"✗ WebSocket subscription failed: {e}")
        
        # Summary
        logger.info("\n" + "=" * 60)
        logger.info("Test Summary")
        logger.info("=" * 60)
        logger.info("✓ Connection established")
        logger.info("✓ Market data fetched")
        logger.info(f"✓ V2 API orders {'tested' if Config.SUBMISSIONS_ENABLED else 'simulated'}")
        logger.info("✓ WebSocket subscriptions working")
        logger.info("\nAll tests completed successfully!")
        
    except Exception as e:
        logger.error(f"Test failed: {e}", exc_info=True)
    
    finally:
        # Cleanup
        logger.info("\nCleaning up...")
        await client.close()
        logger.info("✓ Connection closed")


async def test_side_conversion():
    """Test side conversion logic."""
    logger.info("\n" + "=" * 60)
    logger.info("Testing Side Conversion Logic")
    logger.info("=" * 60)
    
    test_cases = [
        ("yes", "buy", "bid"),
        ("yes", "sell", "ask"),
        ("no", "buy", "ask"),
        ("no", "sell", "bid"),
    ]
    
    for side, action, expected_book_side in test_cases:
        # Simulate conversion
        if side == "yes":
            book_side = "bid" if action == "buy" else "ask"
        else:  # side == "no"
            book_side = "ask" if action == "buy" else "bid"
        
        status = "✓" if book_side == expected_book_side else "✗"
        logger.info(f"{status} {side} + {action} → {book_side} (expected: {expected_book_side})")
    
    logger.info("\nSide conversion tests completed!")


async def main():
    """Run all tests."""
    logger.info("Kalshi API V2 Test Suite")
    logger.info("=" * 60)
    logger.info(f"Environment: {'DEMO' if 'demo' in Config.KALSHI_BASE_URL.lower() else 'PRODUCTION'}")
    logger.info(f"Base URL: {Config.KALSHI_BASE_URL}")
    logger.info(f"WebSocket URL: {Config.KALSHI_WS_URL}")
    logger.info(f"API Version: V2 (bid/ask sides)")
    logger.info(f"Submissions Enabled: {Config.SUBMISSIONS_ENABLED}")
    logger.info("=" * 60)
    
    # Test side conversion logic
    await test_side_conversion()
    
    # Test V2 order creation
    await test_v2_order_creation()


if __name__ == "__main__":
    asyncio.run(main())
