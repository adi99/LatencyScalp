"""
Test script for Kalshi WebSocket implementation.

This script verifies the WebSocket connection and subscription functionality
according to the official Kalshi WebSocket API v2 documentation.

Usage:
    python scripts/check_kalshi_websocket.py
"""

import asyncio
import json
import sys
from pathlib import Path

# Keep structured status output usable with the default Windows console.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from config import Config
from src.kalshi.websocket import KalshiWebSocket
from src.utils.logger import get_logger

logger = get_logger(__name__)


async def test_websocket_connection():
    """Test basic WebSocket connection and authentication."""
    logger.info("=" * 60)
    logger.info("Testing Kalshi WebSocket Connection")
    logger.info("=" * 60)
    
    # Validate config
    errors = Config.validate()
    if errors:
        logger.error("Configuration errors:")
        for error in errors:
            logger.error(f"  - {error}")
        return False
    
    logger.info(f"WebSocket URL: {Config.KALSHI_WS_URL}")
    logger.info(f"API Key ID: {Config.KALSHI_API_KEY_ID[:8]}...")
    
    # Create WebSocket client
    ws = KalshiWebSocket(
        ws_url=Config.KALSHI_WS_URL,
        key_id=Config.KALSHI_API_KEY_ID,
        private_key_path=Config.KALSHI_PRIVATE_KEY_PATH
    )
    
    # Track received messages
    messages_received = {
        'orderbook_snapshot': 0,
        'orderbook_delta': 0,
        'subscribed': 0,
        'error': 0
    }
    
    def on_orderbook(data):
        """Handle orderbook updates."""
        msg_type = data.get('type')
        if msg_type == 'orderbook_snapshot':
            messages_received['orderbook_snapshot'] += 1
            msg = data.get('msg', {})
            ticker = msg.get('market_ticker', 'unknown')
            logger.info(f"📊 Orderbook snapshot received for {ticker}")
            
            # Log orderbook details
            yes_levels = len(msg.get('yes_dollars_fp', []))
            no_levels = len(msg.get('no_dollars_fp', []))
            logger.info(f"   YES levels: {yes_levels}, NO levels: {no_levels}")
            
        elif msg_type == 'orderbook_delta':
            messages_received['orderbook_delta'] += 1
            msg = data.get('msg', {})
            ticker = msg.get('market_ticker', 'unknown')
            
            # Check if this update was caused by our own order
            if 'client_order_id' in msg:
                logger.info(
                    f"📈 Orderbook delta for {ticker} "
                    f"(caused by your order: {msg['client_order_id']})"
                )
            else:
                logger.debug(f"📈 Orderbook delta for {ticker}")
    
    # Register callback
    ws.on_orderbook_update(on_orderbook)
    
    try:
        # Connect to WebSocket
        logger.info("\n🔌 Connecting to Kalshi WebSocket...")
        await ws.connect()
        logger.info("✅ Connected successfully!")
        
        # Test 1: Get markets via WebSocket RPC
        logger.info("\n📋 Test 1: Fetching markets via WebSocket RPC...")
        try:
            markets_response = await ws.get_markets(limit=5, status="open")
            markets = markets_response.get('msg', {}).get('markets', [])
            logger.info(f"✅ Received {len(markets)} markets")
            
            if markets:
                test_ticker = markets[0].get('ticker')
                logger.info(f"   Using market: {test_ticker}")
                
                # Test 2: Subscribe to orderbook
                logger.info(f"\n📊 Test 2: Subscribing to orderbook for {test_ticker}...")
                await ws.subscribe_orderbook([test_ticker])
                
                # Listen for messages for 10 seconds
                logger.info("\n👂 Listening for orderbook updates (10 seconds)...")
                listen_task = asyncio.create_task(ws.listen())
                
                try:
                    await asyncio.wait_for(
                        asyncio.shield(listen_task),
                        timeout=10.0
                    )
                except asyncio.TimeoutError:
                    logger.info("⏱️  Timeout reached")
                
                # Cancel listen task
                listen_task.cancel()
                try:
                    await listen_task
                except asyncio.CancelledError:
                    pass
                
                # Test 3: Get account balance
                logger.info("\n💰 Test 3: Fetching account balance...")
                try:
                    balance_response = await ws.get_balance()
                    balance = balance_response.get('msg', {}).get('balance', 0)
                    logger.info(f"✅ Account balance: ${balance / 100:.2f}")
                except Exception as e:
                    logger.warning(f"⚠️  Could not fetch balance: {e}")
                
                # Test 4: Get positions
                logger.info("\n📍 Test 4: Fetching positions...")
                try:
                    positions_response = await ws.get_positions()
                    positions = positions_response.get('msg', {}).get('market_positions', [])
                    required_fields = {
                        'ticker', 'position_fp', 'market_exposure_dollars'
                    }
                    invalid_positions = [
                        position for position in positions
                        if not required_fields.issubset(position)
                    ]
                    if invalid_positions:
                        raise ValueError(
                            "Position response does not match the current Kalshi "
                            "schema (ticker, position_fp, market_exposure_dollars)"
                        )
                    logger.info(f"✅ Active positions: {len(positions)}")
                except ValueError as e:
                    logger.error(f"❌ Invalid position schema: {e}")
                    return False
                except Exception as e:
                    logger.warning(f"⚠️  Could not fetch positions: {e}")
                
            else:
                logger.warning("⚠️  No open markets found")
                
        except Exception as e:
            logger.error(f"❌ RPC test failed: {e}")
            return False
        
        # Print summary
        logger.info("\n" + "=" * 60)
        logger.info("Test Summary")
        logger.info("=" * 60)
        logger.info(f"Orderbook snapshots: {messages_received['orderbook_snapshot']}")
        logger.info(f"Orderbook deltas: {messages_received['orderbook_delta']}")
        logger.info(f"Errors: {messages_received['error']}")
        
        if messages_received['orderbook_snapshot'] > 0:
            logger.info("\n✅ WebSocket implementation working correctly!")
            return True
        else:
            logger.warning("\n⚠️  No orderbook snapshots received")
            return False
        
    except Exception as e:
        logger.error(f"❌ Test failed: {e}", exc_info=True)
        return False
    
    finally:
        # Close connection
        logger.info("\n🔌 Closing WebSocket connection...")
        await ws.close()
        logger.info("✅ Connection closed")


async def test_subscription_management():
    """Test subscription management (add/remove markets)."""
    logger.info("\n" + "=" * 60)
    logger.info("Testing Subscription Management")
    logger.info("=" * 60)
    
    ws = KalshiWebSocket(
        ws_url=Config.KALSHI_WS_URL,
        key_id=Config.KALSHI_API_KEY_ID,
        private_key_path=Config.KALSHI_PRIVATE_KEY_PATH
    )
    
    try:
        await ws.connect()
        
        # Get some markets
        markets_response = await ws.get_markets(limit=3, status="open")
        markets = markets_response.get('msg', {}).get('markets', [])
        
        if len(markets) < 2:
            logger.warning("⚠️  Need at least 2 markets for this test")
            return False
        
        ticker1 = markets[0].get('ticker')
        ticker2 = markets[1].get('ticker')
        
        # Subscribe to first market
        logger.info(f"\n📊 Subscribing to {ticker1}...")
        await ws.subscribe_orderbook([ticker1])
        await asyncio.sleep(2)
        
        # Add second market to subscription
        logger.info(f"\n📊 Adding {ticker2} to subscription...")
        await ws.subscribe_orderbook([ticker2])
        await asyncio.sleep(2)
        
        # Unsubscribe from first market
        logger.info(f"\n📊 Unsubscribing from {ticker1}...")
        await ws.unsubscribe(ticker1)
        await asyncio.sleep(2)
        
        logger.info("\n✅ Subscription management test completed")
        return True
        
    except Exception as e:
        logger.error(f"❌ Subscription test failed: {e}", exc_info=True)
        return False
    
    finally:
        await ws.close()


async def main():
    """Run all tests."""
    logger.info("Starting Kalshi WebSocket Tests")
    logger.info("Based on: https://docs.kalshi.com/getting_started/quick_start_websockets")
    
    # Test 1: Basic connection and subscriptions
    test1_passed = await test_websocket_connection()
    
    # Test 2: Subscription management
    test2_passed = await test_subscription_management()
    
    # Final summary
    logger.info("\n" + "=" * 60)
    logger.info("Final Test Results")
    logger.info("=" * 60)
    logger.info(f"Connection Test: {'✅ PASSED' if test1_passed else '❌ FAILED'}")
    logger.info(f"Subscription Test: {'✅ PASSED' if test2_passed else '❌ FAILED'}")
    
    if test1_passed and test2_passed:
        logger.info("\n🎉 All tests passed!")
        return 0
    else:
        logger.error("\n❌ Some tests failed")
        return 1


if __name__ == "__main__":
    exit_code = asyncio.run(main())
    sys.exit(exit_code)
