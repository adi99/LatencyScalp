"""PositionManager: positions, held cost, fees and dust."""
import asyncio
import json
from decimal import Decimal

import pytest

from src.strategy.portfolio_risk import PortfolioRiskEngine
from src.strategy.position_manager import PositionManager
from tests.strategy.portfolio_risk_helpers import limits


class TestPositionManager:
    @pytest.mark.asyncio
    async def test_binary_kelly_uses_probability_edge_without_low_price_overbet(self):
        manager = PositionManager(
            max_total_exposure=100,
            max_correlated_exposure=100,
        )

        # p=0.10, q=0.15: quarter-Kelly premium fraction is
        # 0.25 * (q-p)/(1-p) = 0.013888..., or 13 whole 10-cent contracts.
        size = await manager.calculate_position_size(
            ticker="KXTEST-KELLY",
            edge=0.05,
            price=10,
        )

        assert size == 13

    @pytest.mark.asyncio
    async def test_pending_buy_reservation_blocks_overspending(self):
        # $100 bankroll but only $5 of exposure allowed: 10 contracts at 50c.
        manager = PositionManager(
            max_total_exposure=5,
            max_correlated_exposure=100,
            bankroll=100,
        )

        approved = await manager.reserve_pending_order(
            client_order_id="order-1",
            ticker="KXNBA-26MAY11GSWLAL-GSW",
            side="yes",
            action="buy",
            size=10,
            price=50,
            edge=1.0,
            max_pending_orders=10,
        )

        assert approved == 10
        assert await manager.calculate_position_size(
            ticker="KXNBA-26MAY11GSWLAL-GSW",
            edge=1.0,
            price=50,
        ) == 0
        assert manager._total_exposure_unlocked() == 5

    @pytest.mark.asyncio
    async def test_pending_buy_reservation_counts_against_correlated_exposure(self):
        manager = PositionManager(
            max_total_exposure=100,
            max_correlated_exposure=5,
        )

        approved = await manager.reserve_pending_order(
            client_order_id="order-1",
            ticker="KXNBA-26MAY11GSWLAL-GSW",
            side="yes",
            action="buy",
            size=10,
            price=50,
            edge=1.0,
            max_pending_orders=10,
        )

        assert approved == 10
        assert await manager.calculate_position_size(
            ticker="KXNBA-26MAY11GSWLAL-LAL",
            edge=1.0,
            price=50,
        ) == 0

    @pytest.mark.asyncio
    async def test_max_pending_buy_orders_is_enforced(self):
        manager = PositionManager(
            max_total_exposure=100,
            max_correlated_exposure=100,
        )

        first = await manager.reserve_pending_order(
            client_order_id="order-1",
            ticker="KXNBA-26MAY11GSWLAL-GSW",
            side="yes",
            action="buy",
            size=1,
            price=50,
            edge=1.0,
            max_pending_orders=1,
        )
        second = await manager.reserve_pending_order(
            client_order_id="order-2",
            ticker="KXNBA-26MAY11BOSNYK-BOS",
            side="yes",
            action="buy",
            size=1,
            price=50,
            edge=1.0,
            max_pending_orders=1,
        )

        assert first == 1
        assert second == 0

    @pytest.mark.asyncio
    async def test_partial_fill_reduces_pending_exposure(self):
        manager = PositionManager(
            max_total_exposure=100,
            max_correlated_exposure=100,
        )

        await manager.reserve_pending_order(
            client_order_id="order-1",
            ticker="KXNBA-26MAY11GSWLAL-GSW",
            side="yes",
            action="buy",
            size=10,
            price=50,
            edge=1.0,
            max_pending_orders=10,
        )

        await manager.release_pending_order("order-1", filled_size=4)

        pending = await manager.get_pending_orders()
        assert pending[0]["size"] == 6
        assert pending[0]["exposure"] == 3
        assert manager._total_exposure_unlocked() == 3

    @pytest.mark.asyncio
    async def test_sell_reservation_cannot_exceed_held_side_position(self):
        manager = PositionManager(
            max_total_exposure=100,
            max_correlated_exposure=100,
        )
        await manager.add_position(
            ticker="KXTEST-MARKET",
            side="yes",
            size=3,
            price=50,
            edge=0.05,
        )

        approved = await manager.reserve_pending_order(
            client_order_id="exit-1",
            ticker="KXTEST-MARKET",
            side="yes",
            action="sell",
            size=10,
            price=51,
            edge=0.0,
        )

        assert approved == 3
        pending = await manager.get_pending_orders()
        assert pending[0]["size"] == 3
        assert pending[0]["exposure"] == 0.0

    @pytest.mark.asyncio
    async def test_second_pending_sell_is_rejected_after_position_fully_reserved(self):
        manager = PositionManager(
            max_total_exposure=100,
            max_correlated_exposure=100,
        )
        await manager.add_position(
            ticker="KXTEST-MARKET",
            side="no",
            size=2,
            price=45,
            edge=0.04,
        )

        first = await manager.reserve_pending_order(
            client_order_id="exit-1",
            ticker="KXTEST-MARKET",
            side="no",
            action="sell",
            size=2,
            price=46,
            edge=0.0,
        )
        second = await manager.reserve_pending_order(
            client_order_id="exit-2",
            ticker="KXTEST-MARKET",
            side="no",
            action="sell",
            size=1,
            price=46,
            edge=0.0,
        )

        assert first == 2
        assert second == 0

    @pytest.mark.asyncio
    async def test_opposite_sides_same_ticker_are_tracked_separately(self):
        manager = PositionManager(
            max_total_exposure=100,
            max_correlated_exposure=100,
        )

        await manager.add_position(
            ticker="KXTEST-MARKET",
            side="yes",
            size=3,
            price=40,
            edge=0.05,
        )
        await manager.add_position(
            ticker="KXTEST-MARKET",
            side="no",
            size=2,
            price=45,
            edge=0.04,
        )

        yes_position = await manager.get_position("KXTEST-MARKET", side="yes")
        no_position = await manager.get_position("KXTEST-MARKET", side="no")
        ambiguous_position = await manager.get_position("KXTEST-MARKET")

        assert yes_position["side"] == "yes"
        assert yes_position["size"] == 3
        assert no_position["side"] == "no"
        assert no_position["size"] == 2
        assert ambiguous_position is None

    @pytest.mark.asyncio
    async def test_oversized_close_is_capped_to_held_size(self):
        manager = PositionManager(
            max_total_exposure=100,
            max_correlated_exposure=100,
        )

        await manager.add_position(
            ticker="KXTEST-MARKET",
            side="yes",
            size=3,
            price=40,
            edge=0.05,
        )

        pnl = await manager.close_position(
            ticker="KXTEST-MARKET",
            side="yes",
            exit_price=60,
            size=10,
        )

        assert pnl == pytest.approx(0.60)
        assert await manager.get_position("KXTEST-MARKET", side="yes") is None
        assert manager.daily_pnl == pytest.approx(0.60)

    @pytest.mark.asyncio
    async def test_partial_close_pnl_not_double_counted_in_statistics(self):
        manager = PositionManager(
            max_total_exposure=100,
            max_correlated_exposure=100,
        )

        await manager.add_position(
            ticker="KXTEST-MARKET",
            side="yes",
            size=10,
            price=40,
            edge=0.05,
        )
        await manager.record_trade(
            ticker="KXTEST-MARKET",
            side="yes",
            action="buy",
            size=10,
            price=40,
            edge=0.05,
        )

        pnl = await manager.close_position(
            ticker="KXTEST-MARKET",
            side="yes",
            exit_price=60,
            size=4,
        )
        await manager.record_trade(
            ticker="KXTEST-MARKET",
            side="yes",
            action="sell",
            size=4,
            price=60,
            edge=0.0,
        )

        position = await manager.get_position("KXTEST-MARKET", side="yes")
        stats = await manager.get_statistics()

        assert pnl == pytest.approx(0.80)
        assert position["realized_pnl"] == pytest.approx(0.80)
        assert manager.daily_pnl == pytest.approx(0.80)
        assert stats["total_pnl"] == pytest.approx(0.80)


TICKER = "KXTEST-GAME-HOME"


OTHER = "KXTEST-GAME-AWAY"


def manager():
    return PositionManager(10000, 10000)


async def buy_fills(pm, side="yes", prices=(50, 51, 51)):
    for price in prices:
        await pm.add_position(TICKER, side, 1, price, 0.05)


class TestExactPositionCost:
    """Exact held-cost accounting across incremental fills, exits and recovery."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes", "no"])
    async def test_three_fills_sell_at_51_produces_one_cent_not_three(self, side):
        pm = manager()
        await buy_fills(pm, side)
        position = await pm.get_position(TICKER, side, include_cost_basis=True)
        assert position['size'] == 3
        assert position['entry_price'] == pytest.approx(152 / 3)
        assert Decimal(position['total_cost_cents']) == 152
        assert pm._total_exposure_unlocked() == 1.52

        assert await pm.close_position(TICKER, 51, side=side) == 0.01
        assert pm.daily_pnl == 0.01
        assert pm._total_exposure_unlocked() == 0.0
        assert await pm.get_position(TICKER, side) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes", "no"])
    async def test_repeated_small_fills_match_single_aggregate_basis(self, side):
        pm = manager()
        prices = (49, 51, 51, 50, 51) * 100
        await buy_fills(pm, side, prices)
        position = await pm.get_position(TICKER, side, include_cost_basis=True)
        assert position['size'] == len(prices)
        assert Decimal(position['total_cost_cents']) == sum(prices)
        assert position['entry_price'] == pytest.approx(sum(prices) / len(prices))
        assert pm._total_exposure_unlocked() == sum(prices) / 100
        assert await pm.close_position(TICKER, 51, side=side) == (51 * len(prices) - sum(prices)) / 100

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes", "no"])
    async def test_partial_exit_then_buy_preserves_remaining_average_cost(self, side):
        pm = manager()
        await buy_fills(pm, side)
        first = await pm.close_position(TICKER, 51, size=1, side=side)
        partial = await pm.get_position(TICKER, side)
        assert partial['size'] == 2
        assert partial['entry_price'] == pytest.approx(152 / 3)
        assert partial['realized_pnl'] == pytest.approx(1 / 300)
        assert pm._total_exposure_unlocked() == pytest.approx(304 / 300)

        await pm.add_position(TICKER, side, 1, 49, 0.05)
        remaining = await pm.get_position(TICKER, side)
        assert remaining['size'] == 3
        assert remaining['entry_price'] == pytest.approx((304 / 3 + 49) / 3)
        # Total spend = 201 cents, total proceeds = 204 cents.
        second = await pm.close_position(TICKER, 51, side=side)
        assert first + second == pytest.approx(0.03)
        assert pm.daily_pnl == 0.03
        assert pm._total_exposure_unlocked() == 0

    @pytest.mark.asyncio
    async def test_partial_exits_consume_all_basis_without_residue(self):
        pm = manager()
        await buy_fills(pm)
        pnls = [await pm.close_position(TICKER, 51, size=1, side="yes") for _ in range(3)]
        assert pnls == pytest.approx([1 / 300] * 3)
        assert sum(pnls) == pytest.approx(0.01)
        assert pm.daily_pnl == 0.01
        assert not pm._position_accounting
        await pm.add_position(TICKER, "yes", 1, 40, 0.05)
        assert await pm.close_position(TICKER, 41, side="yes") == 0.01
        assert pm.daily_pnl == 0.02

    @pytest.mark.asyncio
    async def test_yes_and_no_costs_stay_separate_and_no_is_not_complemented(self):
        pm = manager()
        await buy_fills(pm, "yes")
        await buy_fills(pm, "no", (30, 31, 31))
        assert pm._total_exposure_unlocked() == 2.44
        assert await pm.close_position(TICKER, 51, side="yes") == 0.01
        assert pm._total_exposure_unlocked() == 0.92
        assert await pm.close_position(TICKER, 31, side="no") == 0.01
        assert pm.daily_pnl == 0.02

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes", "no"])
    async def test_reconciled_fractional_cent_price_survives_fills_and_exits(self, side):
        pm = manager()
        await pm.replace_positions([{
            'ticker': TICKER, 'side': side, 'size': 2, 'entry_price': 50.5,
            'total_cost_cents': '101',
        }])
        assert (await pm.get_position(TICKER, side))['entry_price'] == 50.5
        await pm.add_position(TICKER, side, 1, 51, .05)
        assert pm._total_exposure_unlocked() == 1.52
        assert await pm.close_position(TICKER, 51, side=side) == 0.01

    @pytest.mark.asyncio
    async def test_reconciliation_uses_exact_cost_instead_of_lossy_average(self):
        pm = manager()
        await pm.replace_positions([{
            'ticker': TICKER, 'side': 'yes', 'size': 3,
            'entry_price': float(Decimal(152) / 3), 'total_cost_cents': '152',
        }])
        assert pm._total_exposure_unlocked() == 1.52
        assert await pm.close_position(TICKER, 51, side='yes') == 0.01

    @pytest.mark.asyncio
    async def test_replacements_clear_old_basis_and_pending_orders(self):
        pm = manager()
        await buy_fills(pm)
        await pm.replace_pending_orders([{
            'client_order_id': 'pending', 'ticker': OTHER, 'side': 'yes',
            'action': 'buy', 'size': 2, 'price': 50,
        }])
        await pm.replace_positions([{
            'ticker': TICKER, 'side': 'no', 'size': 2, 'entry_price': 30.5,
            'total_cost_cents': '61',
        }])
        assert await pm.get_position(TICKER, 'yes') is None
        assert await pm.get_pending_orders() == []
        assert pm._total_exposure_unlocked() == 0.61
        assert await pm.close_position(TICKER, 31, side='no') == 0.01
        await pm.replace_positions([])
        assert not pm._position_accounting
        assert pm._total_exposure_unlocked() == 0

    @pytest.mark.asyncio
    async def test_lossless_opt_in_snapshots_are_json_safe(self):
        pm = manager()
        await buy_fills(pm)
        await pm.close_position(TICKER, 51, size=1, side='yes')
        display = await pm.get_position(TICKER, 'yes')
        assert 'total_cost_cents' not in display
        assert isinstance(display['entry_price'], float)
        assert isinstance(display['realized_pnl'], float)
        snapshots = await pm.get_all_positions(include_cost_basis=True)
        # Dates require serialization; exact financial fields already do not.
        for snapshot in snapshots:
            snapshot['entry_time'] = snapshot['entry_time'].isoformat()
            for lot in snapshot['lots']:
                lot['entry_time'] = lot['entry_time'].isoformat()
        restored = manager()
        await restored.replace_positions(json.loads(json.dumps(snapshots)))
        before = await pm.get_position(TICKER, 'yes', include_cost_basis=True)
        after = await restored.get_position(TICKER, 'yes', include_cost_basis=True)
        assert before['total_cost_cents'] == after['total_cost_cents']
        assert before['realized_pnl_exact'] == after['realized_pnl_exact']
        assert await pm.close_position(TICKER, 51, side='yes') == await restored.close_position(TICKER, 51, side='yes')

    @pytest.mark.asyncio
    @pytest.mark.parametrize("limit", ['total', 'correlated'])
    async def test_true_cost_blocks_risk_that_rounded_average_would_allow(self, limit):
        pm = PositionManager(1.515 if limit == 'total' else 100,
                             1.515 if limit == 'correlated' else 100)
        await buy_fills(pm)
        assert pm._total_exposure_unlocked() == 1.52
        assert pm._correlated_exposure_unlocked('KXTEST-GAME') == 1.52
        assert await pm.calculate_position_size(OTHER, 1.0, 1) == 0

    @pytest.mark.asyncio
    async def test_pending_and_filled_exposure_sum_actual_costs(self):
        pm = manager()
        await buy_fills(pm)
        await pm.replace_pending_orders([{
            'client_order_id': 'pending', 'ticker': OTHER, 'side': 'no',
            'action': 'buy', 'size': 1, 'price': 51,
        }])
        assert pm._total_exposure_unlocked(include_pending=False) == 1.52
        assert pm._total_exposure_unlocked() == 2.03
        assert pm._correlated_exposure_unlocked('KXTEST-GAME') == 2.03
        stats = await pm.get_statistics()
        assert stats['total_exposure'] == 2.03
        assert stats['pending_exposure'] == 0.51

    @pytest.mark.asyncio
    async def test_concurrent_fills_are_atomic_and_fees_keep_public_pnl_numeric(self):
        pm = manager()
        await asyncio.gather(*[pm.add_position(TICKER, 'yes', 1, p, .05) for p in (50, 51, 51)])
        assert await pm.close_position(TICKER, 51, side='yes') == 0.01
        for _ in range(10):
            await pm.deduct_fees_from_daily_pnl(0.001)
        assert pm.daily_pnl == 0.0
        assert isinstance(pm.daily_pnl, float)

    @pytest.mark.asyncio
    async def test_zero_exit_is_noop_and_oversized_exit_consumes_only_held_cost(self):
        pm = manager()
        await buy_fills(pm)
        assert await pm.close_position(TICKER, 51, size=0, side='yes') == 0
        assert pm._total_exposure_unlocked() == 1.52
        assert await pm.close_position(TICKER, 51, size=10, side='yes') == 0.01

    @pytest.mark.asyncio
    async def test_invalid_replacement_cost_does_not_erase_existing_accounting(self):
        pm = manager()
        await buy_fills(pm)
        with pytest.raises(ValueError):
            await pm.replace_positions([{
                'ticker': TICKER, 'side': 'yes', 'size': 2, 'total_cost_cents': 'NaN',
            }])
        assert pm._total_exposure_unlocked() == 1.52
        assert await pm.close_position(TICKER, 51, side='yes') == 0.01


class TestDailyPnlFees:
    """Daily P&L is net of entry and exit fees."""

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


async def reserve(manager, identity, ticker='PM-a', minimum=5):
    return await manager.reserve_pending_order(client_order_id=identity, ticker=ticker, side='yes',
        action='buy', size=10, price=50, edge=.3, risk_context={'min_order_size': minimum})


class TestPolymarketDustBudget:
    @pytest.mark.asyncio
    async def test_concurrent_entries_cannot_exceed_the_full_residual_budget(self):
        manager = PositionManager(1000, 1000, max_polymarket_dust_exposure=3)
        sizes = await asyncio.gather(reserve(manager, 'one'), reserve(manager, 'two', 'PM-b'))
        assert sum(size > 0 for size in sizes) == 1
        dust = (await manager.get_portfolio_risk_snapshot())['polymarket_dust']
        assert dust['potential_dollars'] == pytest.approx(2.495)
        assert dust['actual_unsellable_dollars'] == 0

    @pytest.mark.asyncio
    async def test_actual_partial_fill_and_pending_remainder_share_the_cap(self):
        manager = PositionManager(1000, 1000, max_polymarket_dust_exposure=3)
        assert await reserve(manager, 'entry') > 0
        await manager.add_position('PM-a', 'yes', 2, 50, .3, risk_context={'min_order_size': 5})
        await manager.release_pending_order('entry', filled_size=2)
        assert await manager.polymarket_dust_within_limit()
        assert await reserve(manager, 'other', 'PM-b') == 0
        await manager.release_pending_order('entry')
        dust = (await manager.get_portfolio_risk_snapshot())['polymarket_dust']
        assert dust['actual_unsellable_dollars'] == 1
        assert dust['potential_dollars'] == 1

    @pytest.mark.asyncio
    async def test_unknown_minimum_and_zero_budget_block_entries_without_blocking_sells(self):
        manager = PositionManager(1000, 1000, max_polymarket_dust_exposure=0)
        assert await reserve(manager, 'unknown', minimum=None) == 0
        assert await reserve(manager, 'known') == 0
        await manager.add_position('PM-a', 'yes', 10, 50, .3, risk_context={'min_order_size': 5})
        assert await manager.reserve_pending_order(client_order_id='exit', ticker='PM-a', side='yes',
            action='sell', size=10, price=50, edge=0) == 10

    def test_existing_subminimum_holdings_are_settlement_exposure(self):
        risk = PortfolioRiskEngine(limits())
        result = risk.snapshot([dict(ticker='PM-a', side='yes', size=2, entry_price=50,
                                    risk_context={'min_order_size': 5})], [])
        assert result['settlement_exposure'] == 1

    @pytest.mark.asyncio
    async def test_minimum_change_rechecks_reserved_risk(self):
        manager = PositionManager(1000, 1000, max_polymarket_dust_exposure=3)
        assert await reserve(manager, 'entry') > 0
        manager.set_market_minimum('PM-a', 10)
        assert not await manager.polymarket_dust_within_limit()
