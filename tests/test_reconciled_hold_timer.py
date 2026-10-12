"""Reconciled positions keep their exchange entry time for hold-time limits."""

import pytest
import asyncio
import time
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from tests.ledger_stub import LedgerStub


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
