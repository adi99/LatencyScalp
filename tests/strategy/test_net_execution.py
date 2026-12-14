"""Net execution value and review regressions."""

from types import SimpleNamespace
from unittest.mock import AsyncMock
import asyncio
import time

import pytest

from src.deployment.latency_gates import LatencyBudgets
from src.strategy.execution_value import estimate
from src.strategy.net_execution import (
    summarize_exits,
    profitability_failures,
    observed_cap,
    cohort_evidence,
    execution_cohort,
)
from src.utils.liquidity_filter import FeeCalculator
from tests.deployment.rollout_helpers import evidence
from tests.strategy.exit_monitor.exit_orders_helpers import setup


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

    def test_kalshi_needs_profitable_complete_samples(self):
        sample = evidence()
        assert profitability_failures(sample, 20) == []
        sample['execution_quality']['net_execution_by_venue']['kalshi']['lower_bound_net_per_share'] = -.01
        assert 'kalshi' in ';'.join(profitability_failures(sample, 20))
        del sample['execution_quality']['net_execution_by_venue']['kalshi']
        assert 'kalshi' in ';'.join(profitability_failures(sample, 20))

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

    def test_live_execution_model_can_collect_evidence_and_keeps_loss_cap(self):
        import main
        from src.strategy.execution_quality import ExecutionQualityEngine
        quality = ExecutionQualityEngine()
        bot = main.LatencyBot.__new__(main.LatencyBot)
        bot.executor = SimpleNamespace(execution_quality=quality)
        bot.orderbook_manager = SimpleNamespace(get_depth=lambda *a: 1000)
        bot.fee_calculator = SimpleNamespace(calculate_profit_after_fees=lambda **k: k['edge'] * k['size'])
        bot._pinnacle_reference_age = lambda event: .5
        value = bot._execution_value('TEST', .95, 50, 49, 10, {'sport_id': 4})
        assert value['net_per_share'] > 0
        cohort = value['execution_cohort']
        assert not value['cohort_qualified']
        for i in range(20):
            quality.record_realized_exit(exit_row(str(i), execution_cohort=cohort))
        assert bot._execution_value('TEST', .95, 50, 49, 10, {'sport_id': 4})['cohort_qualified']
        assert not bot._execution_value('TEST', .95, 50, 49, 10, {'sport_id': 5})['cohort_qualified']
        quality.realized_exits.clear()
        for i in range(20):
            quality.record_realized_exit(exit_row(str(i), net_pnl_dollars=-1, execution_cohort=cohort))
        quality.record_realized_exit(exit_row('partial', quantity=1, position_closed=False))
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


# Execution value

def value(**changes):
    # Kalshi taker fees: ceil(0.07 x C x P x (1 - P)) to the cent, each way.
    args = dict(ask=50, bid=49, fair=.55, size=100, horizon=0, fill_probability=1,
                convergence_probability=1, decay_per_second=.1, buffer_cents=0,
                fee_calculator=FeeCalculator(fee_coefficient=.07), ticker='KX-test',
                reversal_probability=0, failed_exit_probability=0)
    return estimate(**{**args, **changes})


def test_round_trip_fees_and_spread_counted_once():
    result = value()
    assert result['expected_exit_bid_cents'] == pytest.approx(54)
    assert result['round_trip_fees_dollars'] == pytest.approx(3.49)
    assert result['conditional_net_dollars'] == pytest.approx(.51)


def test_delay_fill_and_adverse_selection_reduce_expected_value():
    base = value()
    assert value(fill_probability=.2)['expected_net_dollars'] == pytest.approx(base['expected_net_dollars']*.2)
    assert value(horizon=5)['expected_net_dollars'] < base['expected_net_dollars']
    assert value(convergence_probability=.2)['net_per_share'] < 0
    assert value(buffer_cents=2)['net_per_share'] < 0


def test_reversals_and_failed_exits_can_reverse_an_apparently_profitable_fill():
    assert value()['conditional_net_dollars'] > 0
    result = value(reversal_probability=.25, failed_exit_probability=.02)
    assert result['conditional_net_dollars'] < 0
    assert sum(s['probability_given_fill'] for s in result['scenarios']) == pytest.approx(1)
    assert value(failed_exit_probability=1)['conditional_net_dollars'] == pytest.approx(-51.75)
    assert value(reversal_probability=1)['expected_exit_bid_cents'] == 44


def test_failed_liquidation_charges_only_the_entry_fee_even_with_a_fee_floor():
    result = value(failed_exit_probability=1, fee_calculator=FeeCalculator(min_fee=.02))
    assert result['round_trip_fees_dollars'] == pytest.approx(2)
    assert result['conditional_net_dollars'] == pytest.approx(-52)


def test_observed_losing_fills_cap_the_prior_and_bad_observations_fail_closed():
    assert value(observed_net_per_share=-.03)['conditional_net_dollars'] == -3
    assert value(observed_net_per_share=1)['conditional_net_dollars'] == value()['conditional_net_dollars']
    assert value(observed_net_per_share=float('nan')) is None
    assert value(reversal_probability=.9, failed_exit_probability=.2) is None


def test_execution_value_preserves_exact_one_cent_floor():
    result = value(fair=.90, size=29, observed_net_per_share=.01)
    assert result['net_per_share'] == .01
    below_floor = value(fair=.90, size=29, observed_net_per_share=.00999)
    assert below_floor['net_per_share'] < .01


@pytest.mark.parametrize('changes', [dict(horizon=None), dict(horizon=float('nan')),
    dict(size=0), dict(bid=None), dict(ask=True), dict(fill_probability=2)])
def test_missing_or_invalid_inputs_fail_closed(changes):
    assert value(**changes) is None


def test_execution_value_ranks_above_old_liquidity_weights():
    from src.strategy.opportunity_scorer import Opportunity, OpportunityScorer
    scorer = OpportunityScorer()
    def opportunity(ticker, ev, score):
        result = Opportunity(ticker, 'yes', 'buy', 50, 100, .1)
        result.total_score = score
        result.execution = {'risk_context': {'execution_value': {'expected_net_dollars': ev}}}
        return result
    scorer.add_opportunity(opportunity('cheap', 2, .6))
    scorer.add_opportunity(opportunity('expensive', 1, 1))
    assert scorer.get_best_opportunities(1)[0].ticker == 'cheap'


@pytest.mark.parametrize('clock,expected', [('session', 20), ('other-process', None)])
def test_submission_timing_requires_same_clock_and_terminal_evidence(clock, expected):
    from src.strategy.latency_report import build_latency_report
    stamp = lambda ms: {'monotonic_ns': ms * 1_000_000}
    context = dict(signal_id='s', clock_session_id='session', ticker='KX-x',
                   fair_probability=.6, intended_quantity=1, received=stamp(1),
                   decision_completed=stamp(2))
    base = dict(signal_id='s', client_order_id='o', clock_session_id=clock)
    rows = [dict(base, stage='http_attempt_started', observed=stamp(10)),
            dict(base, stage='fill_processed', observed=stamp(31), received=stamp(30),
                 fill_id='f', price_cents=50, quantity=1),
            dict(base, stage='order_terminal', observed=stamp(40),
                 terminal_reconciled=True, filled_quantity=1)]
    metrics = build_latency_report([context], rows)['latency_ms']
    assert metrics['submission_to_first_fill']['p50'] == expected
    assert metrics['submission_to_terminal_resolution']['p99'] == (30 if expected else None)


def test_host_comparison_preserves_returns_and_cohorts():
    from scripts.compare_latency import summarize
    result = summarize({'latency_timing': {'latency_ms': {'receipt_to_decision': {}},
                                          'betfair_cohorts': {'incident': {'signal_count': 2}}},
                        'realized_returns': {'daily_net_pnl_dollars': -2, 'operating_mode': 'live'},
                        'benchmark_context': {'region': 'candidate'}})
    assert result['realized_returns']['daily_net_pnl_dollars'] == -2
    assert result['benchmark_context']['region'] == 'candidate'
    assert 'incident' in result['betfair_cohorts']


@pytest.mark.asyncio
async def test_mixed_position_never_credits_exit_to_last_entry_cohort():
    from src.strategy.position_manager import PositionManager
    from src.strategy.execution_value import verification_cohort
    manager = PositionManager(bankroll=1000, max_total_exposure=.5, max_correlated_exposure=.3)
    for kind in ('incident', 'price'):
        await manager.add_position('TEST', 'yes', size=1, price=50, edge=.1,
            risk_context={'betfair_odds_verification': {'verified': True, 'verification_kind': kind}})
    position = await manager.get_position('TEST', side='yes')
    assert verification_cohort(position['risk_context']) == 'mixed'


@pytest.mark.parametrize("source", ["pinnodds_rest", "pinnodds_sse"])
def test_pinnodds_price_evidence_counts_as_a_price_cohort(source):
    from src.strategy.execution_value import verification_cohort
    assert verification_cohort({"price_evidence": {"verified": True, "source": source}}) == "price"


@pytest.mark.parametrize("bid", [None, 0, 52, 60, True, float("nan")])
def test_bot_execution_value_rejects_a_missing_or_unusable_bid(bid):
    # The bid is re-read after awaits; a vanished bid is a rejection, not a TypeError.
    from types import SimpleNamespace
    from main import LatencyBot
    assert LatencyBot._execution_value(SimpleNamespace(), 'TEST', .65, 52, bid, 10, {}) is None
