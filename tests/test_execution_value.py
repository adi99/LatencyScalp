from types import SimpleNamespace
import pytest

from src.strategy.execution_value import estimate
from src.utils.liquidity_filter import FeeCalculator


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


def test_observed_losing_fills_cap_the_prior_and_bad_observations_fail_closed():
    assert value(observed_net_per_share=-.03)['conditional_net_dollars'] == -3
    assert value(observed_net_per_share=1)['conditional_net_dollars'] == value()['conditional_net_dollars']
    assert value(observed_net_per_share=float('nan')) is None
    assert value(reversal_probability=.9, failed_exit_probability=.2) is None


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


import pytest as _pytest


@_pytest.mark.parametrize("bid", [None, 0, 52, 60, True, float("nan")])
def test_bot_execution_value_rejects_a_missing_or_unusable_bid(bid):
    # The bid is re-read after awaits; a vanished bid is a rejection, not a TypeError.
    from types import SimpleNamespace
    from main import LatencyBot
    assert LatencyBot._execution_value(SimpleNamespace(), 'TEST', .65, 52, bid, 10, {}) is None
