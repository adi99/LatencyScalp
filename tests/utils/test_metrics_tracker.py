"""Metrics tracker and sell-fill fees."""
import pytest

from src.strategy.executor import TradeExecutor
from src.utils.metrics_tracker import MetricsTracker
from tests.strategy.executor.reconciliation_helpers import _executor, _fill


class TestMetricsTracker:
    @pytest.mark.asyncio
    async def test_no_side_pnl_uses_no_contract_price_space(self, tmp_path):
        tracker = MetricsTracker(
            metrics_file=str(tmp_path / "metrics.json"),
            batch_size=100,
            batch_interval=3600,
        )

        await tracker.record_trade_entry(
            trade_id="trade-no-1",
            market_ticker="KXTEST-MARKET-NO",
            side="no",
            entry_price=35,
            quantity=10,
            edge=0.05,
            pinnacle_price=0.45,
            kalshi_price=0.35,
        )
        await tracker.record_trade_exit(
            trade_id="trade-no-1",
            exit_price=45,
            fees_paid=0.20,
            close_reason="convergence",
        )

        trade = tracker.trades[0]
        assert trade.pnl == pytest.approx(0.80)
        assert trade.win is True

    @pytest.mark.asyncio
    async def test_no_side_lower_exit_price_is_loss(self, tmp_path):
        tracker = MetricsTracker(
            metrics_file=str(tmp_path / "metrics.json"),
            batch_size=100,
            batch_interval=3600,
        )

        await tracker.record_trade_entry(
            trade_id="trade-no-1",
            market_ticker="KXTEST-MARKET-NO",
            side="no",
            entry_price=45,
            quantity=10,
            edge=0.05,
            pinnacle_price=0.55,
            kalshi_price=0.45,
        )
        await tracker.record_trade_exit(
            trade_id="trade-no-1",
            exit_price=35,
            fees_paid=0.20,
            close_reason="stop_loss",
        )

        trade = tracker.trades[0]
        assert trade.pnl == pytest.approx(-1.20)
        assert trade.win is False


class TestSellFillFees:
    """Each actual sell fill allocates its fee exactly once in metrics."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('side', ['yes', 'no'])
    async def test_two_fills_on_one_exit_record_only_current_fee(self, side, tmp_path):
        e, monitor, sell = await _executor('sell', side)
        position = e.position_manager.positions[f'TEST:{side}']
        position['client_order_id'] = 'entry'
        e.trade_metadata['entry'] = dict(client_order_id='entry', fees_paid=.20, filled_size=10)
        e.metrics_tracker = MetricsTracker(str(tmp_path / 'metrics.json'))
        await e.metrics_tracker.record_trade_entry('entry', 'TEST', side, 50, 10, .2, .65, .5)
        await e.position_manager.deduct_fees_from_daily_pnl(.20)

        for i in range(2):
            fill = _fill(sell, trade_id=f'exit-{i}', size=5)
            fill['fee_cost'] = '0.1000'
            await e.handle_fill_update(fill)
            await e.handle_fill_update(fill)  # Duplicate must not add a fee again.

        assert [trade.fees_paid for trade in e.metrics_tracker.trades] == pytest.approx([.20, .20])
        assert sum(trade.fees_paid for trade in e.metrics_tracker.trades) == pytest.approx(.40)
        assert sum(trade.pnl for trade in e.metrics_tracker.trades) == pytest.approx(-.40)
        assert e.position_manager.daily_pnl == pytest.approx(-.40)
        assert not await e.position_manager.get_all_positions()

    @pytest.mark.asyncio
    async def test_reconciled_repeating_average_keeps_exact_exchange_cost(self):
        e, monitor, metadata = await _executor()
        recovered = TradeExecutor._extract_exchange_position({
            'ticker': 'RECOVERED', 'position_fp': '3.00', 'market_exposure_dollars': '1.52',
        })
        assert recovered['total_cost_cents'] == '152.00'
        await e.position_manager.replace_positions([recovered])
        assert await e.position_manager.close_position('RECOVERED', 51, side='yes') == .01
