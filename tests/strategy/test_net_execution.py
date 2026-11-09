"""Net execution value and review regressions."""
import asyncio
import time
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.deployment.latency_gates import LatencyBudgets
from src.strategy.net_execution import (
    summarize_exits,
    profitability_failures,
    observed_cap,
    cohort_evidence,
    execution_cohort,
)
from tests.strategy.exit_monitor.exit_orders_helpers import setup
from tests.deployment.rollout_helpers import evidence


def exit_row(identity='p', **changes):
    return dict(dict(fill_id=identity, position_id=identity, venue='kalshi',
                     entry_quantity=10, quantity=10, net_pnl_dollars=1,
                     fees_known=True, position_closed=True), **changes)


class TestNetExecution:
    def test_partial_fills_count_as_one_trade_and_preserve_losses(self):
        rows = [exit_row(fill_id='a', quantity=4, net_pnl_dollars=1, position_closed=False),
                exit_row(fill_id='b', quantity=6, net_pnl_dollars=-2)]
        result = summarize_exits(rows)['kalshi']
        assert result['closed_positions'] == 1
        assert result['net_pnl_dollars'] == -1
        assert summarize_exits(rows + rows) == summarize_exits(rows)
        assert summarize_exits(rows[1:])['kalshi']['closed_positions'] == 0

    @pytest.mark.parametrize('changes', [dict(fees_known=False), dict(position_closed=False),
                                        dict(net_pnl_dollars=float('nan')), dict(position_id=None)])
    def test_missing_fees_incomplete_and_nonfinite_returns_cannot_qualify(self, changes):
        result = summarize_exits([exit_row(**changes)])['kalshi']
        assert result['closed_positions'] == 0
        assert result['incomplete_positions'] == 1

    def test_gate_rejects_positive_gross_markout_with_losing_net_returns(self):
        sample = evidence()
        sample['execution_quality']['markouts_cents']['1000']['mean'] = .01
        sample['execution_quality']['net_execution_by_venue'] = summarize_exits(
            [exit_row(str(i), net_pnl_dollars=-1) for i in range(30)])
        with pytest.raises(ValueError, match='kalshi net execution'):
            LatencyBudgets.calibrate(sample, now=1000)

    def test_each_enabled_venue_needs_profitable_complete_samples(self):
        sample = evidence()
        sample['trading_venues'] = 'both'
        assert 'polymarket' in ';'.join(profitability_failures(sample, 20))
        sample['execution_quality']['net_execution_by_venue']['polymarket'] = deepcopy(
            sample['execution_quality']['net_execution_by_venue']['kalshi'])
        assert profitability_failures(sample, 20) == []
        sample['execution_quality']['net_execution_by_venue']['polymarket']['lower_bound_net_per_share'] = -.01
        assert 'polymarket' in ';'.join(profitability_failures(sample, 20))

    def test_one_large_win_does_not_qualify_an_uncertain_sample(self):
        rows = [exit_row(str(i), net_pnl_dollars=100 if i == 0 else -1) for i in range(20)]
        result = summarize_exits(rows)['kalshi']
        assert result['net_pnl_dollars'] > 0
        assert result['lower_bound_net_per_share'] < 0

    @pytest.mark.parametrize('field', ['net_execution_open_positions', 'net_execution_pending_orders'])
    def test_profitable_closes_cannot_hide_trapped_or_unconfirmed_exposure(self, field):
        sample = evidence()
        sample['execution_quality'][field] = 1
        assert 'flat portfolio' in ';'.join(profitability_failures(sample, 20))
        sample['execution_quality'].pop(field)
        assert 'flat portfolio' in ';'.join(profitability_failures(sample, 20))


class TestReviewRegressions:
    """Regressions for lost loss evidence and cancellation head-of-line blocking."""

    def test_partial_exit_does_not_remove_negative_cap(self):
        rows = [exit_row(str(i), net_pnl_dollars=-1) for i in range(20)]
        assert observed_cap(summarize_exits(rows)['kalshi']) == pytest.approx(-.1)
        rows.append(exit_row('partial', quantity=1, position_closed=False))
        assert observed_cap(summarize_exits(rows)['kalshi']) == pytest.approx(-.1)

    def test_cohort_evidence_does_not_borrow_other_conditions_or_partial_winners(self):
        cohort = execution_cohort(4, .5, 1, .1, .5)
        rows = [exit_row(str(i), execution_cohort=cohort) for i in range(20)]
        assert cohort_evidence(rows, 'kalshi', cohort)['qualified']
        for other in (execution_cohort(5, .5, 1, .1, .5),
                      execution_cohort(4, 4, 1, .1, .5),
                      execution_cohort(4, .5, 3, .1, .5),
                      execution_cohort(4, .5, 1, .8, .5),
                      execution_cohort(4, .5, 1, .1, 4), None):
            assert not cohort_evidence(rows, 'kalshi', other)['qualified']
        rows.append(exit_row('partial', quantity=1, execution_cohort=cohort, position_closed=False))
        assert not cohort_evidence(rows, 'kalshi', cohort)['qualified']
        assert observed_cap(cohort_evidence(rows, 'kalshi', cohort)) == pytest.approx(.1)

    @pytest.mark.asyncio
    async def test_slow_cancel_does_not_block_another_stop_or_duplicate_cancels(self):
        monitor, position, book, _ = setup('yes', 'stop_loss', size=8, depth=100)
        first = {**position, 'ticker': 'FIRST'}
        monitor.register_position('FIRST', 'yes', 50, 65, 'entry-first')
        monitor.position_manager.get_all_positions = AsyncMock(return_value=[first, position])
        monitor.pending_exit_orders['FIRST:yes'] = ('maker-first', time.time())
        monitor.maker_exit_orders['FIRST:yes'] = 'maker-first'
        entered, release, sold = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def cancel(_):
            entered.set()
            await release.wait()
            return True
        monitor.executor.cancel_resting_order = AsyncMock(side_effect=cancel)
        original = monitor._check_exit_conditions
        async def conditions(p):
            return await original(position if p['ticker'] == 'FIRST' else p)
        monitor._check_exit_conditions = conditions
        monitor.executor.execute_trade = AsyncMock(side_effect=lambda **_: sold.set() or 'exit')
        await monitor.start()
        try:
            await asyncio.wait_for(entered.wait(), 1)
            await asyncio.wait_for(sold.wait(), 1)
            assert not release.is_set()
            await monitor._supervise_maker_exit(first, 'FIRST:yes', monitor.pending_exit_orders['FIRST:yes'])
            assert monitor.executor.cancel_resting_order.await_count == 1
        finally:
            await monitor.stop()
        assert not monitor._maker_cancel_tasks

    def test_production_requires_comparable_evidence_and_keeps_loss_cap(self, monkeypatch):
        import main
        from src.strategy.execution_quality import ExecutionQualityEngine
        quality = ExecutionQualityEngine()
        bot = main.LatencyBot.__new__(main.LatencyBot)
        bot.executor = SimpleNamespace(execution_quality=quality)
        bot.orderbook_manager = SimpleNamespace(get_depth=lambda *a: 1000)
        bot.fee_calculator = SimpleNamespace(calculate_profit_after_fees=lambda **k: k['edge'] * k['size'])
        bot._pinnacle_reference_age = lambda event: .5
        monkeypatch.setattr(main.Config, 'DEPLOYMENT_STAGE', 'tiny_production')
        value = bot._execution_value('TEST', .95, 50, 49, 10, {'sport_id': 4})
        assert value['net_per_share'] > 0
        cohort = value['execution_cohort']
        monkeypatch.setattr(main.Config, 'DEPLOYMENT_STAGE', 'production')
        assert bot._execution_value('TEST', .95, 50, 49, 10, {'sport_id': 4}) is None
        for i in range(20):
            quality.record_realized_exit(exit_row(str(i), execution_cohort=cohort))
        assert bot._execution_value('TEST', .95, 50, 49, 10, {'sport_id': 4})['cohort_qualified']
        assert bot._execution_value('TEST', .95, 50, 49, 10, {'sport_id': 5}) is None
        quality.realized_exits.clear()
        for i in range(20):
            quality.record_realized_exit(exit_row(str(i), net_pnl_dollars=-1, execution_cohort=cohort))
        quality.record_realized_exit(exit_row('partial', quantity=1, position_closed=False))
        monkeypatch.setattr(main.Config, 'DEPLOYMENT_STAGE', 'tiny_production')
        assert bot._execution_value('TEST', .95, 50, 49, 10, {'sport_id': 4})['net_per_share'] <= -.1

    def test_restored_evidence_expires_and_does_not_qualify_current_run(self):
        from src.strategy.execution_quality import ExecutionQualityEngine
        quality = ExecutionQualityEngine()
        cohort = execution_cohort(4, .5, 1, .1, .5)
        now = time.time()
        quality.execution_history.extend(exit_row(str(i), execution_cohort=cohort, observed_at=now)
                                         for i in range(20))
        assert cohort_evidence(quality.admission_execution_evidence(), 'kalshi', cohort)['qualified']
        assert quality.net_execution_summary()['kalshi']['closed_positions'] == 0
        for row in quality.execution_history:
            row['observed_at'] = now - 86401
        assert not quality.admission_execution_evidence()

    @pytest.mark.asyncio
    async def test_live_history_reload_excludes_paper_and_old_records(self):
        from datetime import datetime, timedelta, timezone
        from src.storage.ledger import TransactionalLedger
        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        await ledger.initialize()
        try:
            await ledger.record_execution_samples([
                dict(sample_id=mode, run_id=mode, kind='realized_exit',
                     details=exit_row(mode, mode=mode)) for mode in ('live', 'shadow')])
            rows = await ledger.recent_live_execution_exits(datetime.now(timezone.utc) - timedelta(hours=24))
            assert [r['fill_id'] for r in rows] == ['live']
            assert not await ledger.recent_live_execution_exits(datetime.now(timezone.utc) + timedelta(seconds=1))
        finally:
            await ledger.close()

    @pytest.mark.asyncio
    async def test_adding_different_execution_cohort_cannot_relabel_the_position(self):
        from src.strategy.position_manager import PositionManager
        manager = PositionManager(bankroll=1000, max_total_exposure=.5, max_correlated_exposure=.3)
        first = execution_cohort(4, .5, 1, .1, .5)
        other = execution_cohort(4, 4, 1, .1, .5)
        for cohort in (first, other, other):
            await manager.add_position('TEST', 'yes', size=1, price=50, edge=.1,
                risk_context={'execution_value': {'execution_cohort': cohort}})
        position = await manager.get_position('TEST', side='yes')
        assert position['risk_context']['execution_value']['execution_cohort'] is None
