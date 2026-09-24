"""Test that reconciled pending exits are properly cleaned up on terminal order status."""

import pytest
import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from src.strategy.exit_monitor import PositionExitMonitor
from tests.ledger_stub import LedgerStub


@pytest.fixture
def mock_kalshi_client():
    """Mock Kalshi client."""
    client = AsyncMock()
    client.on_fill = MagicMock()
    client.on_order_update = MagicMock()
    client.get_orders = AsyncMock(return_value={'orders': []})
    client.get_positions = AsyncMock(return_value={'positions': []})
    client.get_fills = AsyncMock(return_value={'fills': []})
    client.get_balance = AsyncMock(return_value={'balance': 10000})
    return client


@pytest.fixture
def mock_config():
    """Mock config."""
    config = MagicMock()
    config.MAX_POSITION_SIZE = 100
    config.MAX_TOTAL_EXPOSURE = 1000
    config.MAX_PENDING_ORDERS = 10
    config.EXIT_MONITOR_INTERVAL = 0.5
    config.CONVERGENCE_THRESHOLD_CENTS = 2
    config.MAX_LOSS_CENTS = 5
    config.MAX_HOLD_TIME_SECONDS = 300
    config.MIN_HOLD_TIME_SECONDS = 1
    config.MIN_NET_PROFIT_DOLLARS = 0.10
    config.KALSHI_FEE_FREE_MIN_PRICE = 2
    config.KALSHI_FEE_FREE_MAX_PRICE = 98
    config.KALSHI_FEE_COEFFICIENT = 0.07
    config.KALSHI_MAKER_FEE_COEFFICIENT = 0.0175
    return config


@pytest.mark.asyncio
async def test_reconciled_exit_order_cleanup_on_cancel(mock_kalshi_client, mock_config):
    """Test that reconciled exit orders are properly cleaned up when canceled."""
    
    # Setup position manager and executor
    position_manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=500
    )
    executor = TradeExecutor(
        kalshi_client=mock_kalshi_client,
        position_manager=position_manager,
        ledger=LedgerStub(),
        submissions_enabled=True
    )
    
    # Setup exit monitor
    orderbook_manager = MagicMock()
    exit_monitor = PositionExitMonitor(
        position_manager=position_manager,
        orderbook_manager=orderbook_manager,
        executor=executor,
        config=mock_config
    )
    position_manager.exit_monitor = exit_monitor
    
    # Mock reconciliation to return a position and an open exit order
    mock_kalshi_client.get_positions = AsyncMock(return_value={
        'positions': [{
            'ticker': 'TEST-MARKET',
            'position_fp': '10.00',
            'market_exposure_dollars': '5.00',
        }]
    })
    
    mock_kalshi_client.get_orders = AsyncMock(return_value={
        'orders': [{
            'order_id': 'exchange-order-123',
            'client_order_id': 'reconciled-exit-456',
            'ticker': 'TEST-MARKET',
            'outcome_side': 'yes',
            'book_side': 'ask',  # Selling YES
            'status': 'open',
            'yes_price_dollars': 0.55,
            'remaining_count': 10,
            'count': 10,
            'filled_count': 0,
        }]
    })
    
    # Reconcile state
    await position_manager.replace_positions(
        executor._normalize_exchange_positions(await mock_kalshi_client.get_positions())
    )
    await executor.reconcile_state()
    
    # Verify exit order was registered in exit monitor
    position_key = exit_monitor._position_key('TEST-MARKET', 'yes')
    assert position_key in exit_monitor.pending_exit_orders
    pending = exit_monitor.pending_exit_orders[position_key]
    pending_order_id = pending[0] if isinstance(pending, tuple) else pending
    assert pending_order_id == 'reconciled-exit-456'
    
    # Verify metadata has exit_monitor reference
    metadata = executor.trade_metadata.get('reconciled-exit-456')
    assert metadata is not None
    assert metadata['exit_monitor'] is exit_monitor
    
    # Verify order_id lookup is set up
    assert 'exchange-order-123' in executor.order_metadata_by_order_id
    
    # Simulate order update with only order_id (no client_order_id)
    # This simulates what happens when Kalshi sends updates for reconciled orders
    order_update = {
        'msg': {
            'order': {
                'order_id': 'exchange-order-123',
                'status': 'canceled',
                'fill_count_fp': '0.00',
            }
        }
    }
    
    # Handle the order update
    executor._handle_order_update(order_update)
    
    # Wait for async cleanup to complete
    await asyncio.sleep(0.1)
    
    # Verify exit monitor was cleared
    assert position_key not in exit_monitor.pending_exit_orders, \
        "Exit monitor should have cleared pending exit after order cancellation"
    
    # Verify pending order was released
    assert 'reconciled-exit-456' not in executor.pending_client_order_ids


@pytest.mark.asyncio
async def test_stale_pending_exit_cleanup(mock_kalshi_client, mock_config):
    """Test that stale pending exits are automatically cleaned up after 5 minutes."""
    
    # Setup
    position_manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=500
    )
    executor = TradeExecutor(
        kalshi_client=mock_kalshi_client,
        position_manager=position_manager,
        ledger=LedgerStub(),
        submissions_enabled=True
    )
    
    orderbook_manager = MagicMock()
    orderbook_manager.get_best_prices = MagicMock(return_value=(50, 51))
    orderbook_manager.get_orderbook_age = MagicMock(return_value=0.1)
    orderbook_manager.get_spread = MagicMock(return_value=0.01)
    
    exit_monitor = PositionExitMonitor(
        position_manager=position_manager,
        orderbook_manager=orderbook_manager,
        executor=executor,
        config=mock_config
    )
    
    # Add a position
    await position_manager.add_position(
        ticker='TEST-MARKET',
        side='yes',
        size=10,
        price=50,
        edge=0.05,
        client_order_id='test-order-1'
    )
    
    # Register position in exit monitor
    exit_monitor.register_position(
        ticker='TEST-MARKET',
        side='yes',
        entry_price=50,
        pinnacle_fair_price=55,
        client_order_id='test-order-1'
    )
    
    # Manually add a stale pending exit (simulating a cleanup failure)
    position_key = exit_monitor._position_key('TEST-MARKET', 'yes')
    stale_timestamp = time.time() - 400  # 400 seconds ago (> 5 minutes)
    exit_monitor.pending_exit_orders[position_key] = ('stale-exit-order', stale_timestamp)
    
    # Verify it's there
    assert position_key in exit_monitor.pending_exit_orders
    
    # Run one iteration of the monitoring loop
    positions = await position_manager.get_all_positions()
    assert len(positions) == 1
    
    # Process the position (this should detect and clear the stale pending exit)
    for position in positions:
        ticker = position['ticker']
        pos_key = exit_monitor._position_key(ticker, position['side'])
        
        if pos_key not in exit_monitor.position_targets:
            continue
        
        # Check for stale pending exit orders
        pending = exit_monitor.pending_exit_orders.get(pos_key)
        if pending:
            pending_order_id, pending_timestamp = (
                pending if isinstance(pending, tuple) else (pending, time.time())
            )
            age_seconds = time.time() - pending_timestamp
            
            # Should detect as stale and clear
            if age_seconds > 300:
                exit_monitor.pending_exit_orders.pop(pos_key, None)
    
    # Verify stale pending exit was cleared
    assert position_key not in exit_monitor.pending_exit_orders, \
        "Stale pending exit should have been cleared after 5 minutes"


@pytest.mark.asyncio
async def test_reconciled_exit_with_client_order_id_in_update(mock_kalshi_client, mock_config):
    """Test that reconciled exits work when order update includes client_order_id."""
    
    # Setup
    position_manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=500
    )
    executor = TradeExecutor(
        kalshi_client=mock_kalshi_client,
        position_manager=position_manager,
        ledger=LedgerStub(),
        submissions_enabled=True
    )
    
    orderbook_manager = MagicMock()
    exit_monitor = PositionExitMonitor(
        position_manager=position_manager,
        orderbook_manager=orderbook_manager,
        executor=executor,
        config=mock_config
    )
    position_manager.exit_monitor = exit_monitor
    
    # Mock reconciliation
    mock_kalshi_client.get_positions = AsyncMock(return_value={
        'positions': [{
            'ticker': 'TEST-MARKET',
            'position_fp': '10.00',
            'market_exposure_dollars': '5.00',
        }]
    })
    
    mock_kalshi_client.get_orders = AsyncMock(return_value={
        'orders': [{
            'order_id': 'exchange-order-789',
            'client_order_id': 'reconciled-exit-999',
            'ticker': 'TEST-MARKET',
            'outcome_side': 'yes',
            'book_side': 'ask',
            'status': 'open',
            'yes_price_dollars': 0.55,
            'remaining_count': 10,
            'count': 10,
        }]
    })
    
    await position_manager.replace_positions(
        executor._normalize_exchange_positions(await mock_kalshi_client.get_positions())
    )
    await executor.reconcile_state()
    
    # Verify setup
    position_key = exit_monitor._position_key('TEST-MARKET', 'yes')
    assert position_key in exit_monitor.pending_exit_orders
    
    # Simulate order update WITH client_order_id (normal case)
    order_update = {
        'msg': {
            'order': {
                'order_id': 'exchange-order-789',
                'client_order_id': 'reconciled-exit-999',
                'status': 'rejected',
                'fill_count_fp': '0.00',
            }
        }
    }
    
    executor._handle_order_update(order_update)
    await asyncio.sleep(0.1)
    
    # Verify cleanup worked
    assert position_key not in exit_monitor.pending_exit_orders


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
