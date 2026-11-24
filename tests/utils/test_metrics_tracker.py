"""Metrics tracker and sell-fill fees."""
import pytest

from src.strategy.executor import TradeExecutor
from src.utils.metrics_tracker import MetricsTracker
from tests.strategy.executor.reconciliation_helpers import _executor, _fill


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
