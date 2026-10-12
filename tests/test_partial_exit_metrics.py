"""Test that partial exits are correctly recorded in trade metrics."""

import pytest
from unittest.mock import AsyncMock, MagicMock
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from tests.ledger_stub import LedgerStub


@pytest.fixture
def mock_kalshi_client():
    """Mock Kalshi client."""
    client = AsyncMock()
    client.on_fill = MagicMock()
    client.on_order_update = MagicMock()
    client.create_order = AsyncMock(return_value={'order_id': 'test-order-123'})
    return client


@pytest.mark.asyncio
async def test_partial_exit_metrics_recorded_separately(mock_kalshi_client, tmp_path):
    """Test that partial exits are recorded as separate trades with correct prices."""
    
    # Setup
    metrics_file = tmp_path / "test_metrics.json"
    position_manager = PositionManager(
        max_total_exposure=1000,
        max_correlated_exposure=500
    )
    executor = TradeExecutor(
        kalshi_client=mock_kalshi_client,
        position_manager=position_manager,
        ledger=LedgerStub(),
        submissions_enabled=True,
        metrics_file=str(metrics_file)
    )
    
    # Simulate entry: buy 10 contracts at 50 cents
    entry_client_order_id = 'entry-order-1'
    await position_manager.add_position(
        ticker='TEST-MARKET',
        side='yes',
        size=10,
        price=50,
        edge=0.05,
        client_order_id=entry_client_order_id
    )
    
    await executor.metrics_tracker.record_trade_entry(
        trade_id=entry_client_order_id,
        market_ticker='TEST-MARKET',
        side='yes',
        entry_price=50,
        quantity=10,
        edge=0.05,
        pinnacle_price=0.55,
        kalshi_price=0.50
    )
    
    # Store entry metadata
    executor._store_order_metadata(
        client_order_id=entry_client_order_id,
        metadata={
            'client_order_id': entry_client_order_id,
            'ticker': 'TEST-MARKET',
            'side': 'yes',
            'action': 'buy',
            'price': 50,
            'quantity': 10,
            'edge': 0.05,
            'pinnacle_price': 0.55,
            'kalshi_price': 0.50,
            'filled_size': 10,
            'fees_paid': 0.20  # Entry fees
        }
    )
    
    # First partial exit: sell 5 at 60 cents
    exit1_client_order_id = 'exit-order-1'
    executor._store_order_metadata(
        client_order_id=exit1_client_order_id,
        metadata={
            'client_order_id': exit1_client_order_id,
            'ticker': 'TEST-MARKET',
            'side': 'yes',
            'action': 'sell',
            'price': 60,
            'quantity': 5,
            'fees_paid': 0.10,  # Exit fees
            'close_reason': 'convergence'
        }
    )
    
    # Simulate first partial exit fill
    position_before = await position_manager.get_position('TEST-MARKET', side='yes')
    pnl1 = await position_manager.close_position(
        ticker='TEST-MARKET',
        exit_price=60,
        size=5,
        side='yes'
    )
    position_after = await position_manager.get_position('TEST-MARKET', side='yes')
    
    # Record first partial exit metrics
    entry_metadata = executor.trade_metadata.get(entry_client_order_id)
    exit1_metadata = executor.trade_metadata.get(exit1_client_order_id)
    
    entry_size = position_before.get('size', 5)
    exit_proportion = 5 / entry_size
    entry_fees = entry_metadata.get('fees_paid', 0.0) * exit_proportion
    exit_fees = exit1_metadata.get('fees_paid', 0.0)
    total_fees1 = entry_fees + exit_fees
    
    await executor.metrics_tracker.record_partial_exit(
        trade_id=entry_client_order_id,
        exit_price=60,
        exit_size=5,
        total_size=entry_size,
        fees_paid=total_fees1,
        pnl=pnl1,
        close_reason='convergence'
    )
    
    # Update remaining entry fees
    remaining_proportion = 1.0 - exit_proportion
    entry_metadata['fees_paid'] = entry_metadata.get('fees_paid', 0.0) * remaining_proportion
    
    # Second partial exit: sell remaining 5 at 55 cents
    exit2_client_order_id = 'exit-order-2'
    executor._store_order_metadata(
        client_order_id=exit2_client_order_id,
        metadata={
            'client_order_id': exit2_client_order_id,
            'ticker': 'TEST-MARKET',
            'side': 'yes',
            'action': 'sell',
            'price': 55,
            'quantity': 5,
            'fees_paid': 0.08,
            'close_reason': 'timeout'
        }
    )
    
    # Simulate second partial exit fill
    position_before2 = await position_manager.get_position('TEST-MARKET', side='yes')
    pnl2 = await position_manager.close_position(
        ticker='TEST-MARKET',
        exit_price=55,
        size=5,
        side='yes'
    )
    position_after2 = await position_manager.get_position('TEST-MARKET', side='yes')
    
    # Record second partial exit metrics
    exit2_metadata = executor.trade_metadata.get(exit2_client_order_id)
    
    entry_size2 = position_before2.get('size', 5)
    exit_proportion2 = 5 / entry_size2
    entry_fees2 = entry_metadata.get('fees_paid', 0.0) * exit_proportion2
    exit_fees2 = exit2_metadata.get('fees_paid', 0.0)
    total_fees2 = entry_fees2 + exit_fees2
    
    await executor.metrics_tracker.record_partial_exit(
        trade_id=entry_client_order_id,
        exit_price=55,
        exit_size=5,
        total_size=entry_size2,
        fees_paid=total_fees2,
        pnl=pnl2,
        close_reason='timeout'
    )
    
    # Verify metrics
    tracker = executor.metrics_tracker
    closed = [t for t in tracker.trades if t.pnl is not None]
    stats = {'total_trades': len(closed), 'open_trades': len(tracker.open_trades),
             'total_pnl': round(sum(t.pnl for t in closed), 2)}
    
    # Should have 2 closed trades (one for each partial exit)
    assert stats['total_trades'] == 2, f"Expected 2 trades, got {stats['total_trades']}"
    
    # Verify individual trade records
    trades = executor.metrics_tracker.trades
    assert len(trades) == 2, f"Expected 2 trade records, got {len(trades)}"
    
    # First exit: 5 contracts at 60 cents
    trade1 = trades[0]
    assert trade1.exit_price == 60, f"First exit price should be 60, got {trade1.exit_price}"
    assert trade1.quantity == 5, f"First exit quantity should be 5, got {trade1.quantity}"
    assert trade1.close_reason == 'convergence'
    # P&L = gross exit P&L minus proportionally allocated fees
    expected_pnl1 = ((60 - 50) * 5 / 100.0) - total_fees1
    assert abs(trade1.pnl - expected_pnl1) < 0.01, \
        f"First exit P&L should be ~${expected_pnl1:.2f}, got ${trade1.pnl:.2f}"
    
    # Second exit: 5 contracts at 55 cents
    trade2 = trades[1]
    assert trade2.exit_price == 55, f"Second exit price should be 55, got {trade2.exit_price}"
    assert trade2.quantity == 5, f"Second exit quantity should be 5, got {trade2.quantity}"
    assert trade2.close_reason == 'timeout'
    # P&L = gross exit P&L minus proportionally allocated fees
    expected_pnl2 = ((55 - 50) * 5 / 100.0) - total_fees2
    assert abs(trade2.pnl - expected_pnl2) < 0.01, \
        f"Second exit P&L should be ~${expected_pnl2:.2f}, got ${trade2.pnl:.2f}"
    
    # Total P&L should be sum of both exits
    total_pnl = stats['total_pnl']
    expected_total = expected_pnl1 + expected_pnl2
    assert abs(total_pnl - expected_total) < 0.01, \
        f"Total P&L should be ~${expected_total:.2f}, got ${total_pnl:.2f}"
    
    # Position should be fully closed
    assert position_after2 is None, "Position should be fully closed after second exit"
    
    # No open trades should remain
    assert stats['open_trades'] == 0, f"Expected 0 open trades, got {stats['open_trades']}"


@pytest.mark.asyncio
async def test_full_exit_still_works(mock_kalshi_client, tmp_path):
    """Test that full exits (non-partial) still work correctly."""
    
    # Setup
    metrics_file = tmp_path / "test_metrics2.json"
    position_manager = PositionManager(
        max_total_exposure=1000,
        max_correlated_exposure=500
    )
    executor = TradeExecutor(
        kalshi_client=mock_kalshi_client,
        position_manager=position_manager,
        ledger=LedgerStub(),
        submissions_enabled=True,
        metrics_file=str(metrics_file)
    )
    
    # Entry: buy 10 contracts at 50 cents
    entry_client_order_id = 'entry-order-2'
    await position_manager.add_position(
        ticker='TEST-MARKET-2',
        side='no',
        size=10,
        price=50,
        edge=0.03,
        client_order_id=entry_client_order_id
    )
    
    await executor.metrics_tracker.record_trade_entry(
        trade_id=entry_client_order_id,
        market_ticker='TEST-MARKET-2',
        side='no',
        entry_price=50,
        quantity=10,
        edge=0.03,
        pinnacle_price=0.55,
        kalshi_price=0.50
    )
    
    executor._store_order_metadata(
        client_order_id=entry_client_order_id,
        metadata={
            'client_order_id': entry_client_order_id,
            'ticker': 'TEST-MARKET-2',
            'side': 'no',
            'action': 'buy',
            'price': 50,
            'quantity': 10,
            'fees_paid': 0.20
        }
    )
    
    # Full exit: sell all 10 at 58 cents
    exit_client_order_id = 'exit-order-3'
    executor._store_order_metadata(
        client_order_id=exit_client_order_id,
        metadata={
            'client_order_id': exit_client_order_id,
            'ticker': 'TEST-MARKET-2',
            'side': 'no',
            'action': 'sell',
            'price': 58,
            'quantity': 10,
            'fees_paid': 0.15,
            'close_reason': 'convergence'
        }
    )
    
    # Simulate full exit
    position_before = await position_manager.get_position('TEST-MARKET-2', side='no')
    pnl = await position_manager.close_position(
        ticker='TEST-MARKET-2',
        exit_price=58,
        size=10,
        side='no'
    )
    position_after = await position_manager.get_position('TEST-MARKET-2', side='no')
    
    # Record full exit
    entry_metadata = executor.trade_metadata.get(entry_client_order_id)
    exit_metadata = executor.trade_metadata.get(exit_client_order_id)
    
    entry_size = position_before.get('size', 10)
    exit_proportion = 10 / entry_size
    entry_fees = entry_metadata.get('fees_paid', 0.0) * exit_proportion
    exit_fees = exit_metadata.get('fees_paid', 0.0)
    total_fees = entry_fees + exit_fees
    
    await executor.metrics_tracker.record_partial_exit(
        trade_id=entry_client_order_id,
        exit_price=58,
        exit_size=10,
        total_size=entry_size,
        fees_paid=total_fees,
        pnl=pnl,
        close_reason='convergence'
    )
    
    # Verify
    tracker = executor.metrics_tracker
    closed = [t for t in tracker.trades if t.pnl is not None]
    stats = {'total_trades': len(closed), 'open_trades': len(tracker.open_trades),
             'total_pnl': round(sum(t.pnl for t in closed), 2)}
    assert stats['total_trades'] == 1
    assert stats['open_trades'] == 0
    
    trade = executor.metrics_tracker.trades[0]
    assert trade.exit_price == 58
    assert trade.quantity == 10
    assert position_after is None


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
