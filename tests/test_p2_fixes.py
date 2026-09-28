"""Test P2 bug fixes: NO-side spreads, reconciled hold timers, and fee-adjusted daily P&L."""

import pytest
import asyncio
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock
from src.strategy.opportunity_scorer import OpportunityScorer, Opportunity
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from tests.ledger_stub import LedgerStub


@pytest.fixture
def mock_config():
    """Mock config."""
    config = MagicMock()
    config.MIN_EDGE_THRESHOLD = 0.02
    config.MIN_LIQUIDITY_SCORE = 0.3
    config.LIQUIDITY_DEPTH_WEIGHT = 0.4
    config.LIQUIDITY_SPREAD_WEIGHT = 0.3
    config.LIQUIDITY_VOLUME_WEIGHT = 0.2
    config.LIQUIDITY_STATUS_WEIGHT = 0.1
    return config


class TestNOSideSpreadCalculation:
    """Test that NO-side opportunities use NO-side spreads, not YES-side spreads."""
    
    def test_yes_side_spread_calculation(self):
        """Test that YES opportunities correctly use YES spread."""
        scorer = OpportunityScorer(
            min_edge_threshold=0.02,
            min_total_score=0.3
        )
        
        # Orderbook with different YES and NO spreads
        orderbook = {
            'yes': [
                {'type': 'bid', 'price': 48, 'size': 100},
                {'type': 'ask', 'price': 52, 'size': 100},  # YES spread = 4 cents
            ],
            'no': [
                {'type': 'bid', 'price': 46, 'size': 100},
                {'type': 'ask', 'price': 54, 'size': 100},  # NO spread = 8 cents
            ]
        }
        
        # Calculate spread for YES side
        yes_spread = scorer._get_bid_ask_spread(orderbook, 'yes')
        assert yes_spread == 0.04, f"YES spread should be 0.04, got {yes_spread}"
    
    def test_no_side_spread_calculation(self):
        """Test that NO opportunities correctly use NO spread."""
        scorer = OpportunityScorer(
            min_edge_threshold=0.02,
            min_total_score=0.3
        )
        
        # Orderbook with different YES and NO spreads
        orderbook = {
            'yes': [
                {'type': 'bid', 'price': 48, 'size': 100},
                {'type': 'ask', 'price': 52, 'size': 100},  # YES spread = 4 cents
            ],
            'no': [
                {'type': 'bid', 'price': 46, 'size': 100},
                {'type': 'ask', 'price': 54, 'size': 100},  # NO spread = 8 cents
            ]
        }
        
        # Calculate spread for NO side
        no_spread = scorer._get_bid_ask_spread(orderbook, 'no')
        assert no_spread == 0.08, f"NO spread should be 0.08, got {no_spread}"
    
    def test_liquidity_score_uses_correct_spread(self):
        """Test that liquidity scoring uses the correct side's spread."""
        scorer = OpportunityScorer(
            min_edge_threshold=0.02,
            min_total_score=0.3
        )
        
        # Orderbook with tight YES spread, wide NO spread
        orderbook = {
            'yes': [
                {'type': 'bid', 'price': 49, 'size': 100},
                {'type': 'ask', 'price': 51, 'size': 100},  # YES spread = 2 cents (tight)
            ],
            'no': [
                {'type': 'bid', 'price': 40, 'size': 100},
                {'type': 'ask', 'price': 60, 'size': 100},  # NO spread = 20 cents (wide)
            ]
        }
        
        market_metadata = {
            'volume': 1000,
            'status': 'open'
        }
        
        # YES opportunity should get better liquidity score (tighter spread)
        yes_score = scorer._calculate_liquidity_score(
            market=market_metadata,
            orderbook=orderbook,
            price=50,
            side='yes'
        )
        
        # NO opportunity should get worse liquidity score (wider spread)
        no_score = scorer._calculate_liquidity_score(
            market=market_metadata,
            orderbook=orderbook,
            price=50,
            side='no'
        )
        
        assert yes_score > no_score, \
            f"YES score ({yes_score}) should be higher than NO score ({no_score}) due to tighter spread"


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
            max_position_size=100,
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
            max_position_size=100,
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
        position_manager = PositionManager(100, 1000, 500)
        executor = TradeExecutor(mock_client, position_manager, LedgerStub(), submissions_enabled=True)

        await position_manager.replace_positions(
            executor._normalize_exchange_positions(await mock_client.get_positions())
        )
        await executor.reconcile_state()

        position = await position_manager.get_position('TEST-MARKET-3', side='yes')
        assert position is not None
        assert position['entry_time'].timestamp() == pytest.approx(last_updated)


class TestDailyPnlNetOfFees:
    """Test that daily P&L is net of fees, not gross."""
    
    @pytest.mark.asyncio
    async def test_daily_pnl_deducts_entry_fees(self):
        """Test that entry fill fees are deducted from daily P&L."""
        
        position_manager = PositionManager(
            max_position_size=100,
            max_total_exposure=1000,
            max_correlated_exposure=500
        )
        
        # Initial daily P&L should be 0
        assert position_manager.daily_pnl == 0.0
        
        # Add position (no fees yet)
        await position_manager.add_position(
            ticker='TEST-MARKET',
            side='yes',
            size=10,
            price=50,
            edge=0.05,
            client_order_id='test-1'
        )
        
        # Daily P&L still 0 (no realized P&L yet)
        assert position_manager.daily_pnl == 0.0
        
        # Deduct entry fees
        entry_fees = 0.20
        await position_manager.deduct_fees_from_daily_pnl(entry_fees)
        
        # Daily P&L should now be negative (fees paid)
        assert position_manager.daily_pnl == -0.20, \
            f"Daily P&L should be -$0.20 after entry fees, got ${position_manager.daily_pnl:.2f}"
    
    @pytest.mark.asyncio
    async def test_daily_pnl_net_after_exit(self):
        """Test that daily P&L is net of both entry and exit fees."""
        
        position_manager = PositionManager(
            max_position_size=100,
            max_total_exposure=1000,
            max_correlated_exposure=500
        )
        
        # Add position
        await position_manager.add_position(
            ticker='TEST-MARKET',
            side='yes',
            size=10,
            price=50,
            edge=0.05,
            client_order_id='test-2'
        )
        
        # Deduct entry fees
        entry_fees = 0.20
        await position_manager.deduct_fees_from_daily_pnl(entry_fees)
        assert position_manager.daily_pnl == -0.20
        
        # Close position at profit
        # Entry: 10 @ 50 = $5.00
        # Exit: 10 @ 60 = $6.00
        # Gross P&L: $1.00
        pnl = await position_manager.close_position(
            ticker='TEST-MARKET',
            exit_price=60,
            size=10,
            side='yes'
        )
        
        # Gross P&L should be $1.00
        assert abs(pnl - 1.00) < 0.01, f"Gross P&L should be $1.00, got ${pnl:.2f}"
        
        # Daily P&L after close = -0.20 (entry fees) + 1.00 (gross P&L) = 0.80
        assert abs(position_manager.daily_pnl - 0.80) < 0.01, \
            f"Daily P&L should be $0.80 after close, got ${position_manager.daily_pnl:.2f}"
        
        # Deduct exit fees
        exit_fees = 0.15
        await position_manager.deduct_fees_from_daily_pnl(exit_fees)
        
        # Net daily P&L = 0.80 - 0.15 = 0.65
        assert abs(position_manager.daily_pnl - 0.65) < 0.01, \
            f"Net daily P&L should be $0.65, got ${position_manager.daily_pnl:.2f}"
    
    @pytest.mark.asyncio
    async def test_daily_pnl_with_loss_and_fees(self):
        """Test that daily P&L correctly shows net loss including fees."""
        
        position_manager = PositionManager(
            max_position_size=100,
            max_total_exposure=1000,
            max_correlated_exposure=500
        )
        
        # Add position
        await position_manager.add_position(
            ticker='TEST-MARKET',
            side='no',
            size=20,
            price=55,
            edge=0.03,
            client_order_id='test-3'
        )
        
        # Deduct entry fees
        entry_fees = 0.30
        await position_manager.deduct_fees_from_daily_pnl(entry_fees)
        
        # Close at loss
        # Entry: 20 @ 55 = $11.00
        # Exit: 20 @ 50 = $10.00
        # Gross P&L: -$1.00
        pnl = await position_manager.close_position(
            ticker='TEST-MARKET',
            exit_price=50,
            size=20,
            side='no'
        )
        
        assert abs(pnl - (-1.00)) < 0.01, f"Gross P&L should be -$1.00, got ${pnl:.2f}"
        
        # Daily P&L = -0.30 (entry fees) - 1.00 (loss) = -1.30
        assert abs(position_manager.daily_pnl - (-1.30)) < 0.01, \
            f"Daily P&L should be -$1.30, got ${position_manager.daily_pnl:.2f}"
        
        # Deduct exit fees
        exit_fees = 0.25
        await position_manager.deduct_fees_from_daily_pnl(exit_fees)
        
        # Net daily P&L = -1.30 - 0.25 = -1.55
        assert abs(position_manager.daily_pnl - (-1.55)) < 0.01, \
            f"Net daily P&L should be -$1.55, got ${position_manager.daily_pnl:.2f}"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
