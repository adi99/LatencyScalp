"""Daily P&L is net of entry and exit fees."""

import pytest
import asyncio
from src.strategy.position_manager import PositionManager


class TestDailyPnlNetOfFees:
    """Test that daily P&L is net of fees, not gross."""
    
    @pytest.mark.asyncio
    async def test_daily_pnl_deducts_entry_fees(self):
        """Test that entry fill fees are deducted from daily P&L."""
        
        position_manager = PositionManager(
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
