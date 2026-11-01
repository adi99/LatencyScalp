import subprocess
from unittest.mock import Mock

import pytest

from src.deployment.latency_gates import LatencyBudgets
from src.deployment import DeploymentStage, RolloutManager, RollbackTriggered, LatencyValidationPolicy


def evidence():
    dist = lambda value: {'samples': 30, 'p50': value, 'p95': value}
    return {
        'trading_venues': 'kalshi',
        'ready': True, 'reconciliation': {'status': 'completed'},
        'clock_sync': {'source': 'test-ntp', 'synchronized': True, 'observed_at': 1000, 'offset_ms': 2},
        'latency_timing': {
            'run_id': 'baseline', 'mode': 'live', 'signal_count': 30,
            'submitted_orders': 30, 'confirmed_orders': 30, 'outcomes': {},
            'latency_ms': {'dispatch_to_decision': dist(100), 'queue_to_http': dist(20),
                           'alert_to_gap_closed': dist(2000), 'alert_to_first_fill': dist(400)},
        },
        'execution_quality': {
            'net_execution_open_positions': 0, 'net_execution_pending_orders': 0,
            'net_execution_by_venue': {'kalshi': {
                'closed_positions': 30, 'incomplete_positions': 0, 'net_pnl_dollars': 30,
                'quantity': 300, 'net_per_share': .1, 'lower_bound_net_per_share': .08}},
            'ack_latency_ms': {'count': 30, 'p95': 200},
            'cancellation_latency_ms': {'count': 30, 'p95': 300},
            'markouts_cents': {'1000': {'count': 30, 'mean': 1.5}},
        },
    }


def test_calibration_uses_measurements_with_opportunity_headroom():
    sample = evidence()
    policy = LatencyBudgets.calibrate(sample, now=1000)
    assert policy.signal_age_ms == 125
    assert policy.queue_ms == 25
    assert policy.acknowledgement_ms == 250
    assert policy.cancellation_ms == 375
    assert policy.opportunity_ms == 1000
    assert LatencyBudgets(**policy.to_dict()) == policy
    assert policy.failures(sample, now=1000) == []


@pytest.mark.parametrize('path,value', [
    (('latency_timing', 'latency_ms', 'dispatch_to_decision', 'p95'), 126),
    (('latency_timing', 'latency_ms', 'queue_to_http', 'p95'), 26),
    (('execution_quality', 'ack_latency_ms', 'p95'), 251),
    (('execution_quality', 'cancellation_latency_ms', 'p95'), 376),
    (('execution_quality', 'cancellation_latency_ms', 'count'), 0),
    (('execution_quality', 'markouts_cents', '1000', 'mean'), -1),
    (('clock_sync', 'observed_at'), 900),
    (('clock_sync', 'observed_at'), 1001),
    (('clock_sync', 'offset_ms'), 51),
    (('clock_sync', 'synchronized'), False),
    (('latency_timing', 'clock_skew_samples'), {'dispatch_to_decision': 1}),
    (('latency_timing', 'latency_ms', 'queue_to_http', 'p95'), float('nan')),
])
def test_each_gate_rejects_bad_or_missing_evidence(path, value):
    sample = evidence()
    policy = LatencyBudgets.calibrate(sample, now=1000)
    item = sample
    for key in path[:-1]:
        item = item[key]
    item[path[-1]] = value
    assert policy.failures(sample, now=1000)


@pytest.mark.parametrize('change', ['short_lifetime', 'bad_markout', 'missing_clock', 'missing_samples', 'incomplete'])
def test_calibration_cannot_bless_an_unviable_baseline(change):
    sample = evidence()
    if change == 'short_lifetime':
        sample['latency_timing']['latency_ms']['alert_to_gap_closed']['p50'] = 100
    elif change == 'bad_markout':
        sample['execution_quality']['markouts_cents']['1000']['mean'] = -1
    elif change == 'missing_clock':
        sample.pop('clock_sync')
    elif change == 'missing_samples':
        sample['execution_quality']['cancellation_latency_ms']['count'] = 0
    else:
        sample['latency_timing']['incomplete_signals'] = 1
    with pytest.raises(ValueError):
        LatencyBudgets.calibrate(sample, now=1000)


def test_production_cannot_skip_latency_gate_before_deploy(tmp_path):
    manager = RolloutManager(tmp_path / 'state.json')
    from src.deployment.rollout import RolloutState
    manager._write(RolloutState(stage='shadow', image='old'))
    deploy = Mock()
    with pytest.raises(ValueError, match='calibrated'):
        manager.promote(DeploymentStage.TINY_PRODUCTION, 'image@sha256:' + 'a' * 64,
                        migrate=Mock(), deploy=deploy, probe=Mock(), rollback=Mock())
    deploy.assert_not_called()


def test_budget_failure_triggers_existing_rollback(tmp_path, monkeypatch):
    monkeypatch.setattr('src.deployment.latency_gates.time.time', lambda: 1000)
    sample = evidence()
    budgets = LatencyBudgets.calibrate(sample, now=1000)
    manager = RolloutManager(tmp_path / 'state.json', required_healthy_checks=1)
    from src.deployment.rollout import RolloutState
    manager._write(RolloutState(stage='shadow', image='old'))
    sample['execution_quality']['cancellation_latency_ms']['p95'] = 10000
    rollback = Mock()
    with pytest.raises(RollbackTriggered, match='cancellation'):
        manager.promote(DeploymentStage.TINY_PRODUCTION, 'image@sha256:' + 'a' * 64,
                        migrate=Mock(), deploy=Mock(), probe=lambda: sample, rollback=rollback,
                        latency_policy=LatencyValidationPolicy(), latency_budgets=budgets)
    rollback.assert_called_once_with('old', DeploymentStage.SHADOW)


def test_release_stops_on_failed_frontend_check(tmp_path, monkeypatch):
    from scripts import build_local_release as release
    monkeypatch.setattr(release.shutil, 'which', lambda _: 'npm')
    run = Mock(side_effect=[None, subprocess.CalledProcessError(1, 'npm test')])
    monkeypatch.setattr(release.subprocess, 'run', run)
    with pytest.raises(subprocess.CalledProcessError):
        release.verify_dashboard(tmp_path)
    assert [call.args[0] for call in run.call_args_list] == [['npm', 'ci'], ['npm', 'test']]
