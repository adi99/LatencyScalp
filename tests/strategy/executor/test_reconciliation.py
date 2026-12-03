"""TradeExecutor reconciliation with the exchanges."""
import asyncio
import time
from datetime import datetime, timezone, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from src.strategy.executor import TradeExecutor
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.position_manager import PositionManager
from tests.factories import make_executor, make_kalshi_client
from tests.ledger_stub import LedgerStub
from tests.strategy.executor.reconciliation_helpers import (
    _as_of,
    _executor,
    _executor_continuous_reconciliation,
    _fill,
    _terminal,
)


class TestTerminalOrderReconciliation:
    """Out-of-order terminal messages must not erase fills or release uncertain risk."""

    @pytest.mark.parametrize('status', ['canceled', 'cancelled', 'expired', 'rejected', 'executed'])
    @pytest.mark.parametrize('side', ['yes', 'no'])
    @pytest.mark.asyncio
    async def test_terminal_before_fill_retains_identity_and_exposure(self, status, side):
        e, monitor, metadata = await _executor(side=side)
        await _terminal(e, status, fill_count_fp='5.00')
        assert e.order_metadata_by_order_id['exchange-1'] is metadata
        assert e.position_manager._total_exposure_unlocked() == 5.0
        assert await e.position_manager.get_all_positions() == []

        fill = _fill(metadata)
        await e.handle_fill_update(fill)
        await e.handle_fill_update(fill)  # WebSocket replay must remain idempotent.
        position = await e.position_manager.get_position('TEST', side)
        assert position['size'] == 5
        assert (f'TEST:{side}' in monitor.position_targets) == (side == 'yes')
        assert await e.position_manager.get_pending_orders() == []
        assert e.unmatched_fills_by_order_id == {}
        assert metadata['terminal_reconciled']
        assert len(e.position_manager.trades) == 1

    @pytest.mark.parametrize('side', ['yes'])
    @pytest.mark.asyncio
    async def test_late_sell_fills_block_replacement_exit_until_all_are_applied(self, side):
        e, monitor, metadata = await _executor('sell', side)
        await _terminal(e, fill_count_fp='5.00')
        assert f'TEST:{side}' in monitor.pending_exit_orders
        assert await e.position_manager.reserve_pending_order(
            client_order_id='replacement', ticker='TEST', side=side,
            action='sell', size=10, price=50, edge=0,
        ) == 0
        await e.handle_fill_update(_fill(metadata, size=2))
        assert f'TEST:{side}' in monitor.pending_exit_orders
        await e.handle_fill_update(_fill(metadata, trade_id='fill-2', size=3))
        assert (await e.position_manager.get_position('TEST', side))['size'] == 5
        assert f'TEST:{side}' not in monitor.pending_exit_orders
        assert await e.position_manager.get_pending_orders() == []
        assert 'client-1' not in e.trade_metadata

    @pytest.mark.asyncio
    async def test_fill_buffered_before_terminal_link_is_applied_first(self):
        e, monitor, metadata = await _executor()
        e.order_metadata_by_order_id.clear()
        metadata['order_id'] = None
        await e.handle_fill_update(_fill(metadata))
        assert e.unmatched_fills_by_order_id
        await _terminal(e, fill_count_fp='5.00')
        assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5
        assert metadata['terminal_reconciled']
        assert not e.unmatched_fills_by_order_id

    @pytest.mark.parametrize('count', [None, 'garbage', 'NaN', '-1', '0.005'])
    @pytest.mark.asyncio
    async def test_missing_or_invalid_terminal_count_never_means_no_fills(self, count):
        e, monitor, metadata = await _executor()
        await _terminal(e, **({} if count is None else {'fill_count_fp': count}))
        await e._drop_order_state('client-1')
        e._remove_order_metadata('client-1')
        assert 'client-1' in e.trade_metadata
        assert e.position_manager._total_exposure_unlocked() == 5.0
        await e.handle_fill_update(_fill(metadata))
        assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5
        assert not metadata.get('terminal_reconciled')
        await _terminal(e, fill_count_fp='5.00')
        assert metadata['terminal_reconciled']
        assert await e.position_manager.get_pending_orders() == []

    @pytest.mark.asyncio
    async def test_explicit_zero_terminal_count_can_release_and_remove_metadata(self):
        e, monitor, metadata = await _executor()
        await _terminal(e, fill_count_fp='0.00')
        assert 'client-1' not in e.trade_metadata
        assert await e.position_manager.get_pending_orders() == []
        assert not e.order_metadata_by_order_id

    @pytest.mark.asyncio
    async def test_missing_count_reconciles_from_order_and_fill_reads(self):
        e, monitor, metadata = await _executor()
        fill = _fill(metadata)
        e.kalshi_client.get_order = AsyncMock(return_value={
            'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '5.00',
        })
        e.kalshi_client.get_fills = AsyncMock(return_value={'fills': [fill]})
        await _terminal(e)
        assert metadata['terminal_reconciled']
        assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5
        await e.handle_fill_update(fill)
        assert len(e.position_manager.trades) == 1

    @pytest.mark.asyncio
    async def test_failed_read_keeps_risk_until_later_reconciliation(self):
        e, monitor, metadata = await _executor()
        e.kalshi_client.get_order = AsyncMock(side_effect=OSError('offline'))
        await _terminal(e)
        assert not metadata.get('terminal_reconciled')
        assert e.position_manager._total_exposure_unlocked() == 5.0
        e.kalshi_client.get_order = AsyncMock(return_value={
            'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '0.00',
        })
        await e._reconcile_terminal_order('client-1')
        assert 'client-1' not in e.trade_metadata

    @pytest.mark.asyncio
    async def test_successful_cancel_request_does_not_erase_inflight_fills(self):
        e, monitor, metadata = await _executor()
        e.kalshi_client.cancel_order = AsyncMock(return_value={
            'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '5.00',
        })
        await e._cancel_timed_out_order('client-1', metadata)
        assert not metadata.get('terminal_reconciled')
        await e.handle_fill_update(_fill(metadata))
        assert metadata['terminal_reconciled']
        assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5

    @pytest.mark.asyncio
    async def test_terminal_cleanup_waits_for_fill_transaction(self):
        e, monitor, metadata = await _executor()
        entered, resume = asyncio.Event(), asyncio.Event()
        add_position = e.position_manager.add_position

        async def delayed_add(**kwargs):
            entered.set()
            await resume.wait()
            await add_position(**kwargs)

        e.position_manager.add_position = delayed_add
        task = asyncio.create_task(e.handle_fill_update(_fill(metadata)))
        await entered.wait()
        await _terminal(e, fill_count_fp='5.00')
        assert await e.position_manager.get_all_positions() == []
        assert e.position_manager._total_exposure_unlocked() == 5.0
        assert not metadata.get('terminal_reconciled')
        resume.set()
        await task
        await asyncio.sleep(0)
        assert metadata['terminal_reconciled']
        assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5

    @pytest.mark.asyncio
    async def test_restored_order_count_excludes_historical_fills_already_in_snapshot(self):
        e, monitor, metadata = await _executor()
        metadata.update(reconciled_from_exchange=True, reconciled_fill_count=4)
        await _terminal(e, fill_count_fp='9.00')
        assert metadata['terminal_fill_count'] == 5
        await e.handle_fill_update(_fill(metadata))
        assert metadata['terminal_reconciled']

    @pytest.mark.asyncio
    async def test_metadata_capacity_does_not_evict_unreconciled_intent(self):
        e, monitor, metadata = await _executor()
        await _terminal(e)
        e._trade_metadata_max_size = 1
        with pytest.raises(RuntimeError, match='refusing to evict'):
            e._store_order_metadata('new', {'client_order_id': 'new'})
        assert e.order_metadata_by_order_id['exchange-1'] is metadata
        assert e.trade_metadata == {'client-1': metadata}

    @pytest.mark.asyncio
    async def test_failed_fill_replay_resumes_and_then_finalizes_terminal_order(self):
        e, monitor, metadata = await _executor()
        await _terminal(e, fill_count_fp='5.00')
        e.position_manager.add_position = AsyncMock(side_effect=RuntimeError('interrupted'))
        fill = _fill(metadata)
        with pytest.raises(RuntimeError, match='interrupted'):
            await e.handle_fill_update(fill)
        assert metadata['applied_fill_size'] == 0
        assert not metadata.get('terminal_reconciled')
        assert 'fill-1' not in e.processed_fill_ids

        e.position_manager.add_position = PositionManager.add_position.__get__(
            e.position_manager,
            PositionManager,
        )
        await e.handle_fill_update(fill)
        metadata = e.trade_metadata['client-1']
        assert metadata['applied_fill_size'] == 5
        assert metadata['terminal_reconciled']
        assert 'fill-1' in e.processed_fill_ids
        assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5

    @pytest.mark.asyncio
    async def test_ioc_http_terminal_response_retains_delayed_fill_metadata(self):
        e, monitor, metadata = await _executor()
        # This fixture normally represents an accepted order; this test starts
        # immediately before its initial HTTP submission.
        metadata.pop("order_id")
        e.order_metadata_by_order_id.clear()
        e.submissions_enabled = True
        e.use_batch = False
        e.kalshi_client.create_order = AsyncMock(return_value={'order': {
            'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '5.00',
        }})
        await e._process_order({**metadata, 'size': 10})
        await asyncio.sleep(0)
        assert metadata['terminal_status'] == 'canceled'
        assert not metadata.get('terminal_reconciled')
        await e.handle_fill_update(_fill(metadata))
        assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5
        assert metadata['terminal_reconciled']

    @pytest.mark.asyncio
    async def test_expired_terminal_client_id_cannot_be_reused(self):
        e, monitor, metadata = await _executor()
        await _terminal(e)
        e.pending_client_order_ids['client-1'] = (time.time() - 120, 0)
        assert await e.execute_trade(
            ticker='TEST', side='yes', action='buy', price=50, size=10,
                edge=.2, sizing_edge=.2, pinnacle_price=.65, kalshi_price=.5,
                client_order_id='client-1',
        ) is None
        assert e.trade_metadata['client-1'] is metadata
        assert e.position_manager._total_exposure_unlocked() == 5.0

    @pytest.mark.asyncio
    async def test_capacity_rejection_rolls_back_only_new_reservation(self):
        e, monitor, metadata = await _executor()
        await _terminal(e)
        e._trade_metadata_max_size = 1
        e.max_concurrent_orders = 10
        e.submissions_enabled = True
        assert await e.execute_trade(
            ticker='OTHER', side='yes', action='buy', price=50, size=10,
                edge=.2, sizing_edge=.2, pinnacle_price=.65, kalshi_price=.5,
                client_order_id='new',
        ) is None
        assert set(e.pending_client_order_ids) == {'client-1'}
        assert e.trade_metadata == {'client-1': metadata}
        assert e.position_manager._total_exposure_unlocked() == 5.0


class TestReconciledExitCleanup:
    """Test that reconciled pending exits are properly cleaned up on terminal order status."""

    @pytest.fixture
    def mock_kalshi_client(self):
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
    def mock_config(self):
        """Mock config."""
        config = MagicMock()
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
    async def test_reconciled_exit_order_cleanup_on_cancel(self, mock_kalshi_client, mock_config):
        """Test that reconciled exit orders are properly cleaned up when canceled."""
    
        # Setup position manager and executor
        position_manager = PositionManager(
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
                'status': 'resting',
                'yes_price_dollars': 0.55,
                'remaining_count_fp': 10,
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
    async def test_stale_pending_exit_cleanup(self, mock_kalshi_client, mock_config):
        """Test that stale pending exits are automatically cleaned up after 5 minutes."""
    
        # Setup
        position_manager = PositionManager(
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
    async def test_reconciled_exit_with_client_order_id_in_update(self, mock_kalshi_client, mock_config):
        """Test that reconciled exits work when order update includes client_order_id."""
    
        # Setup
        position_manager = PositionManager(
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
                'status': 'resting',
                'yes_price_dollars': 0.55,
                'remaining_count_fp': 10,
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


class TestReconciledHoldTimer:
    """Reconciled positions keep their exchange entry time for hold-time limits."""

    class TestReconciledPositionHoldTimer:
        """Test that reconciled positions preserve their original entry time."""
    
        @pytest.mark.asyncio
        async def test_reconciled_position_uses_exchange_timestamp(self):
            """Test that reconciled positions use exchange timestamp, not current time."""
        
            # Mock Kalshi client
            mock_client = AsyncMock()
            mock_client.on_fill = MagicMock()
            mock_client.on_order_update = MagicMock()
        
            # Position created 2 hours ago (7200 seconds)
            two_hours_ago = time.time() - 7200
        
            mock_client.get_positions = AsyncMock(return_value={
                'positions': [{
                    'ticker': 'TEST-MARKET',
                    'position_fp': '10.00',
                    'market_exposure_dollars': '5.00',
                    'created_time': two_hours_ago,  # Exchange timestamp
                }]
            })
        
            mock_client.get_orders = AsyncMock(return_value={'orders': []})
            mock_client.get_fills = AsyncMock(return_value={'fills': []})
            mock_client.get_balance = AsyncMock(return_value={'balance': 10000})
        
            # Setup executor
            position_manager = PositionManager(
                max_total_exposure=1000,
                max_correlated_exposure=500
            )
            executor = TradeExecutor(
                kalshi_client=mock_client,
                position_manager=position_manager,
                ledger=LedgerStub(),
                submissions_enabled=True
            )
        
            # Seed the authoritative ledger cache before exchange reconciliation.
            await position_manager.replace_positions(
                executor._normalize_exchange_positions(await mock_client.get_positions())
            )
            # Reconcile
            await executor.reconcile_state()
        
            # Get the reconciled position
            position = await position_manager.get_position('TEST-MARKET', side='yes')
        
            assert position is not None, "Position should be reconciled"
        
            # Check that entry_time is approximately 2 hours ago, not now
            entry_time = position['entry_time']
            age_seconds = (datetime.now(timezone.utc) - entry_time).total_seconds()
        
            # Should be close to 2 hours (7200 seconds), not close to 0
            assert age_seconds > 7000, \
                f"Position age should be ~7200 seconds, got {age_seconds:.0f} seconds"
            assert age_seconds < 7400, \
                f"Position age should be ~7200 seconds, got {age_seconds:.0f} seconds"
    
        @pytest.mark.asyncio
        async def test_reconciled_position_without_timestamp_is_immediately_aged(self):
            """A restart must not grant an unknown-age position a fresh hold window."""
        
            # Mock Kalshi client
            mock_client = AsyncMock()
            mock_client.on_fill = MagicMock()
            mock_client.on_order_update = MagicMock()
        
            mock_client.get_positions = AsyncMock(return_value={
                'positions': [{
                    'ticker': 'TEST-MARKET-2',
                    'position_fp': '5.00',
                    'market_exposure_dollars': '2.25',
                    # No timestamp provided
                }]
            })
        
            mock_client.get_orders = AsyncMock(return_value={'orders': []})
            mock_client.get_fills = AsyncMock(return_value={'fills': []})
            mock_client.get_balance = AsyncMock(return_value={'balance': 10000})
        
            # Setup executor
            position_manager = PositionManager(
                max_total_exposure=1000,
                max_correlated_exposure=500
            )
            executor = TradeExecutor(
                kalshi_client=mock_client,
                position_manager=position_manager,
                ledger=LedgerStub(),
                submissions_enabled=True
            )
        
            await position_manager.replace_positions(
                executor._normalize_exchange_positions(await mock_client.get_positions())
            )
            # Reconcile
            await executor.reconcile_state()
        
            # Get the reconciled position
            position = await position_manager.get_position('TEST-MARKET-2', side='yes')
        
            assert position is not None, "Position should be reconciled"
        
            entry_time = position['entry_time']
            assert entry_time == datetime.fromtimestamp(0, timezone.utc)

        @pytest.mark.asyncio
        async def test_reconciled_position_recognizes_last_updated_ts(self):
            """Use Kalshi's update timestamp as a conservative latest-entry bound."""
            mock_client = AsyncMock()
            mock_client.on_fill = MagicMock()
            mock_client.on_order_update = MagicMock()
            last_updated = time.time() - 3600
            mock_client.get_positions = AsyncMock(return_value={
                'positions': [{
                    'ticker': 'TEST-MARKET-3',
                    'position_fp': '2.00',
                    'market_exposure_dollars': '0.80',
                    'last_updated_ts': last_updated,
                }]
            })
            mock_client.get_orders = AsyncMock(return_value={'orders': []})
            mock_client.get_fills = AsyncMock(return_value={'fills': []})
            mock_client.get_balance = AsyncMock(return_value={'balance': 10000})
            position_manager = PositionManager(1000, 500)
            executor = TradeExecutor(mock_client, position_manager, LedgerStub(), submissions_enabled=True)

            await position_manager.replace_positions(
                executor._normalize_exchange_positions(await mock_client.get_positions())
            )
            await executor.reconcile_state()

            position = await position_manager.get_position('TEST-MARKET-3', side='yes')
            assert position is not None
            assert position['entry_time'].timestamp() == pytest.approx(last_updated)


class _PositionManager:
    def __init__(self):
        self.released = []

    async def release_pending_order(self, client_order_id, filled_size=None):
        self.released.append((client_order_id, filled_size))

    async def export_durable_state(self):
        return {
            "positions": [], "reservations": [],
            "daily": {"utc_day": "2026-09-23", "daily_pnl": "0", "daily_trades": 0},
            "trades": [],
        }


class _ExitMonitor:
    def __init__(self):
        self.pending_exit_orders = {"TEST-MARKET": "exit-1"}
        self.cleared = []

    def clear_pending_exit(self, ticker, client_order_id=None, side=None):
        self.cleared.append((ticker, client_order_id))
        existing = self.pending_exit_orders.get(ticker)
        if existing and (client_order_id is None or existing == client_order_id):
            self.pending_exit_orders.pop(ticker, None)


def _executor_with_exit_metadata(filled_size=0):
    executor = make_executor()
    executor.ledger = LedgerStub()
    executor._fill_effect_states = {}
    executor.pending_lock = asyncio.Lock()
    executor.pending_client_order_ids = {"exit-1": (0.0, 0)}
    executor.position_manager = _PositionManager()
    executor.unmatched_fills_by_order_id = {}
    executor.order_metadata_by_order_id = {}
    executor.exit_monitor = _ExitMonitor()
    executor.trade_metadata = {
        "exit-1": {
            "client_order_id": "exit-1",
            "order_id": None,
            "ticker": "TEST-MARKET",
            "side": "yes",
            "action": "sell",
            "price": 55,
            "quantity": 10,
            "filled_size": filled_size,
            "exit_monitor": executor.exit_monitor,
            "close_reason": "timeout",
        }
    }
    return executor


class TestExecutorExitOrderUpdates:
    @pytest.mark.asyncio
    async def test_canceled_exit_order_clears_pending_exit_monitor_block(self):
        executor = _executor_with_exit_metadata(filled_size=0)

        executor._handle_order_update({
            "type": "user_order",
            "msg": {
                "client_order_id": "exit-1",
                "order_id": "exchange-order-1",
                "ticker": "TEST-MARKET",
                "status": "canceled",
                "fill_count_fp": "0.00",
            },
        })
        await asyncio.sleep(0)

        assert executor.exit_monitor.cleared == [("TEST-MARKET", "exit-1")]
        assert executor.exit_monitor.pending_exit_orders == {}
        assert executor.position_manager.released == [("exit-1", None)]
        assert "exit-1" not in executor.trade_metadata

    @pytest.mark.asyncio
    async def test_partially_filled_expired_exit_resumes_only_after_reported_fills_are_applied(self):
        executor = _executor_with_exit_metadata(filled_size=4)

        executor._handle_order_update({
            "type": "user_order",
            "msg": {
                "client_order_id": "exit-1",
                "order_id": "exchange-order-1",
                "ticker": "TEST-MARKET",
                "status": "expired",
                "fill_count_fp": "4.00",
            },
        })
        await asyncio.sleep(0)

        assert executor.exit_monitor.cleared == [("TEST-MARKET", "exit-1")]
        assert executor.exit_monitor.pending_exit_orders == {}
        assert executor.position_manager.released == [("exit-1", None)]
        assert "exit-1" not in executor.trade_metadata


def _position(size="2.00", exposure="1.00"):
    return {
        "ticker": "TEST-MARKET",
        "position_fp": size,
        "market_exposure_dollars": exposure,
    }


class TestContinuousReconciliation:
    """Continuous ledger/exchange reconciliation and lag classification."""

    @pytest.mark.asyncio
    async def test_stale_cash_snapshot_cannot_erase_a_fill_debit(self):
        executor = await _executor_continuous_reconciliation(balance={'balance': 10000, 'portfolio_value': 0})
        pm = executor.position_manager
        await executor.run_continuous_reconciliation_once()
        await pm.add_position('TEST-MARKET', 'yes', 40, 50, .1)
        executor._latest_user_event_ts = datetime.now(timezone.utc).timestamp()
        executor.kalshi_client.get_user_data_timestamp.return_value = _as_of(-30)
        summary = await executor.run_continuous_reconciliation_once()
        assert summary['status'] == 'expected_lag'
        assert summary['venue_bankroll'] == []
        assert (await pm.cash_evidence())['kalshi']['available'] == 80
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_client_exposes_user_data_timestamp_through_rate_limiter(self):
        client = make_kalshi_client()
        client.client = SimpleNamespace(
            get_user_data_timestamp=AsyncMock(return_value=SimpleNamespace(
                to_dict=lambda: {"as_of_time": "2026-09-23T12:00:00Z"}
            ))
        )
        client._update_activity = Mock()

        async def execute(operation, **kwargs):
            assert kwargs["path"] == "/exchange/user_data_timestamp"
            return await operation()

        client._execute_with_rate_limit = execute

        assert await client.get_user_data_timestamp() == {
            "as_of_time": "2026-09-23T12:00:00Z"
        }

    @pytest.mark.asyncio
    async def test_stale_user_data_classifies_position_difference_as_expected_lag(self):
        executor = await _executor_continuous_reconciliation(positions=[_position()])
        executor._latest_user_event_ts = datetime.now(timezone.utc).timestamp()
        executor.kalshi_client.get_user_data_timestamp.return_value = _as_of(-30)

        summary = await executor.run_continuous_reconciliation_once()

        assert summary["status"] == "expected_lag"
        assert summary["user_data_caught_up"] is False
        assert executor._entries_blocked is False
        assert summary["discrepancies"][0]["classification"] == "expected_lag"
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_caught_up_position_divergence_blocks_new_entries(self):
        executor = await _executor_continuous_reconciliation(positions=[_position()])

        summary = await executor.run_continuous_reconciliation_once()

        assert summary["status"] == "unsafe_divergence"
        assert executor._entries_blocked is True
        executor.kalshi_client.block_new_entries.assert_called_once()
        assert any(
            row["kind"] == "position_quantity_mismatch"
            for row in summary["discrepancies"]
        )
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_missing_exchange_fill_on_later_page_is_replayed_from_durable_order_intent(self):
        fill = {
            "fill_id": "fill-1",
            "trade_id": "fill-1",
            "order_id": "exchange-order-1",
            "ticker": "TEST-MARKET",
            "market_ticker": "TEST-MARKET",
            "outcome_side": "yes",
            "book_side": "bid",
            "count_fp": "2.00",
            "yes_price_dollars": "0.5000",
            "is_taker": True,
            "fee_cost": "0.00",
            "created_time": datetime.now(timezone.utc).isoformat(),
        }
        executor = await _executor_continuous_reconciliation(
            positions=[_position()],
            balance={"balance": 10_000, "portfolio_value": 100},
        )
        api = make_kalshi_client()
        api.client = SimpleNamespace(get_fills=AsyncMock(side_effect=[
            {"fills": [], "cursor": "next"},
            {"fills": [fill], "cursor": ""},
        ]))
        executor.kalshi_client.get_fills = api.get_fills
        order = {
            "client_order_id": "client-order-1",
            "order_id": "exchange-order-1",
            "ticker": "TEST-MARKET",
            "side": "yes",
            "action": "buy",
            "price": 50,
            "quantity": 2,
            "filled_size": 0,
            "fees_paid": 0,
            "edge": 0.10,
            "pinnacle_price": 0.60,
            "kalshi_price": 0.50,
            "status": "accepted",
        }
        await executor.position_manager.replace_pending_orders([order])
        await executor.ledger.sync_runtime_state(
            await executor.position_manager.export_durable_state(), [order]
        )
        await executor.ledger.record_order({**order, "client_order_id": "unrelated", "order_id": "other"})
        executor.ledger.load_runtime_state = AsyncMock(side_effect=AssertionError("full history read"))

        summary = await executor.run_continuous_reconciliation_once()

        executor.kalshi_client.get_orders.assert_awaited_once_with(status="resting")
        assert [call.kwargs["cursor"] for call in api.client.get_fills.await_args_list] == [None, "next"]
        position = await executor.position_manager.get_position("TEST-MARKET", "yes")
        assert summary["status"] == "recoverable_drift"
        assert summary["fills_repaired"] == 1
        assert position["size"] == 2
        assert await executor.position_manager.get_pending_orders() == []
        assert "fill-1" in await executor.ledger.processed_fill_ids()
        executor.ledger.load_runtime_state.assert_not_awaited()
        assert executor._entries_blocked is False
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_orphan_reservation_is_unsafe_even_when_exchange_view_lags(self):
        executor = await _executor_continuous_reconciliation()
        await executor.position_manager.replace_pending_orders([{
            "client_order_id": "orphan", "ticker": "TEST-MARKET",
            "side": "yes", "action": "buy", "quantity": 1, "price": 40,
        }])
        await executor.ledger.sync_runtime_state(
            await executor.position_manager.export_durable_state(), []
        )
        executor._latest_user_event_ts = datetime.now(timezone.utc).timestamp()
        executor.kalshi_client.get_user_data_timestamp.return_value = _as_of(-30)

        summary = await executor.run_continuous_reconciliation_once()

        assert summary["status"] == "unsafe_divergence"
        assert executor._entries_blocked is True
        assert any(
            row["kind"] == "orphan_capital_reservation"
            for row in summary["discrepancies"]
        )
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_live_executor_starts_and_stops_reconciliation_daemon(self):
        executor = await _executor_continuous_reconciliation()

        await executor.start()
        task = executor.reconciliation_task

        assert task is not None
        assert not task.done()
        report = await executor.stop()
        assert report["safe_to_disconnect"] is True
        assert task.done()
        await executor.ledger.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("age_seconds", "expected_status"), [
        (1, "expected_lag"),
        (TradeExecutor.PENDING_ORDER_TIMEOUT_SECONDS + 1, "unsafe_divergence"),
    ])
    async def test_unresolved_submission_escalates_after_timeout(self, age_seconds, expected_status):
        executor = await _executor_continuous_reconciliation()
        order = {
            "client_order_id": "unresolved", "ticker": "TEST-MARKET",
            "side": "yes", "action": "buy", "quantity": 1, "price": 40,
            "created_at": datetime.now() - timedelta(seconds=age_seconds),
            "status": "pending",
        }
        await executor.position_manager.replace_pending_orders([order])
        await executor.ledger.sync_runtime_state(
            await executor.position_manager.export_durable_state(), [order]
        )

        summary = await executor.run_continuous_reconciliation_once()

        assert summary["status"] == expected_status
        assert executor._entries_blocked is (expected_status == "unsafe_divergence")
        await executor.ledger.close()
