from copy import deepcopy

import pytest

from src.strategy.net_execution import summarize_exits, profitability_failures
from src.deployment.latency_gates import LatencyBudgets
from tests.test_latency_deployment_gates import evidence


def exit_row(identity='p', **changes):
    return dict(dict(fill_id=identity, position_id=identity, venue='kalshi',
                     entry_quantity=10, quantity=10, net_pnl_dollars=1,
                     fees_known=True, position_closed=True), **changes)


def test_partial_fills_count_as_one_trade_and_preserve_losses():
    rows = [exit_row(fill_id='a', quantity=4, net_pnl_dollars=1, position_closed=False),
            exit_row(fill_id='b', quantity=6, net_pnl_dollars=-2)]
    result = summarize_exits(rows)['kalshi']
    assert result['closed_positions'] == 1
    assert result['net_pnl_dollars'] == -1
    assert summarize_exits(rows + rows) == summarize_exits(rows)
    assert summarize_exits(rows[1:])['kalshi']['closed_positions'] == 0


@pytest.mark.parametrize('changes', [dict(fees_known=False), dict(position_closed=False),
                                    dict(net_pnl_dollars=float('nan')), dict(position_id=None)])
def test_missing_fees_incomplete_and_nonfinite_returns_cannot_qualify(changes):
    result = summarize_exits([exit_row(**changes)])['kalshi']
    assert result['closed_positions'] == 0
    assert result['incomplete_positions'] == 1


def test_gate_rejects_positive_gross_markout_with_losing_net_returns():
    sample = evidence()
    sample['execution_quality']['markouts_cents']['1000']['mean'] = .01
    sample['execution_quality']['net_execution_by_venue'] = summarize_exits(
        [exit_row(str(i), net_pnl_dollars=-1) for i in range(30)])
    with pytest.raises(ValueError, match='kalshi net execution'):
        LatencyBudgets.calibrate(sample, now=1000)


def test_each_enabled_venue_needs_profitable_complete_samples():
    sample = evidence()
    sample['trading_venues'] = 'both'
    assert 'polymarket' in ';'.join(profitability_failures(sample, 20))
    sample['execution_quality']['net_execution_by_venue']['polymarket'] = deepcopy(
        sample['execution_quality']['net_execution_by_venue']['kalshi'])
    assert profitability_failures(sample, 20) == []
    sample['execution_quality']['net_execution_by_venue']['polymarket']['lower_bound_net_per_share'] = -.01
    assert 'polymarket' in ';'.join(profitability_failures(sample, 20))


def test_one_large_win_does_not_qualify_an_uncertain_sample():
    rows = [exit_row(str(i), net_pnl_dollars=100 if i == 0 else -1) for i in range(20)]
    result = summarize_exits(rows)['kalshi']
    assert result['net_pnl_dollars'] > 0
    assert result['lower_bound_net_per_share'] < 0


@pytest.mark.parametrize('field', ['net_execution_open_positions', 'net_execution_pending_orders'])
def test_profitable_closes_cannot_hide_trapped_or_unconfirmed_exposure(field):
    sample = evidence()
    sample['execution_quality'][field] = 1
    assert 'flat portfolio' in ';'.join(profitability_failures(sample, 20))
    sample['execution_quality'].pop(field)
    assert 'flat portfolio' in ';'.join(profitability_failures(sample, 20))
