"""Rollout and latency deployment gates."""
import json
import subprocess
import sys
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, AsyncMock

import pytest

from src.deployment import (
    DeploymentStage,
    RollbackTriggered,
    RolloutManager,
    healthy_snapshot,
    LatencyValidationPolicy,
)
from src.deployment.latency_gates import LatencyBudgets
from src.storage import TransactionalLedger
from src.strategy.latency_report import build_latency_report, distribution
from src.strategy.latency_tracker import alert_context, timestamp
from tests.factories import make_kalshi_client
from tests.strategy.latency_tracker_helpers import tracker, begin, apply, snapshot
from tests.main.orchestration_helpers import _bot
from tests.storage.ledger_helpers import fill_arguments
from tests.storage.ledger_helpers import _executor_unsent_order_cleanup as _executor
from tests.deployment.rollout_helpers import evidence


IMAGE_A = "registry.example/bot@sha256:" + "a" * 64


IMAGE_B = "registry.example/bot@sha256:" + "b" * 64


def _healthy():
    return {
        "ready": True,
        "reconciliation": {"status": "completed", "discrepancy_count": 0},
    }


class TestDeploymentRollout:
    def test_health_gates_replay_and_connected_stages(self):
        assert healthy_snapshot({"smoke_ok": True}, DeploymentStage.REPLAY)
        assert not healthy_snapshot({}, DeploymentStage.REPLAY)
        assert healthy_snapshot(_healthy(), DeploymentStage.SHADOW)
        assert healthy_snapshot(
            {"ready": True, "reconciliation": {"status": "recoverable_drift"}},
            DeploymentStage.PRODUCTION,
        )
        for snapshot in (
            {"ready": False, "reconciliation": {"status": "completed"}},
            {"ready": True, "reconciliation": {"status": "failed"}},
            {"ready": True, "reconciliation": {"status": "completed", "discrepancy_count": 1}},
        ):
            assert not healthy_snapshot(snapshot, DeploymentStage.SHADOW)

    def test_rollout_persists_promotion_and_requires_order(self, tmp_path: Path):
        events = []
        manager = RolloutManager(tmp_path / "state.json", required_healthy_checks=2)
        state = manager.promote(
            DeploymentStage.REPLAY,
            IMAGE_A,
            migrate=lambda: events.append("migrate"),
            deploy=lambda image, stage: events.append((image, stage)),
            probe=lambda: {"smoke_ok": True},
            rollback=lambda image, stage: events.append(("rollback", image, stage)),
        )
        assert state == manager.load()
        assert state.stage == "replay"
        assert events.count("migrate") == 1

        with pytest.raises(ValueError, match="calibrated"):
            manager.promote(
                DeploymentStage.PRODUCTION, IMAGE_B, migrate=lambda: None,
                deploy=lambda *_: None, probe=_healthy, rollback=lambda *_: None,
            )
        with pytest.raises(ValueError, match="pinned"):
            manager.promote(
                DeploymentStage.SHADOW, "registry.example/bot:latest", migrate=lambda: None,
                deploy=lambda *_: None, probe=_healthy, rollback=lambda *_: None,
            )

    def test_failed_gate_automatically_rolls_back_last_known_good(self, tmp_path: Path):
        manager = RolloutManager(tmp_path / "state.json", required_healthy_checks=1)
        manager.promote(
            DeploymentStage.REPLAY, IMAGE_A, migrate=lambda: None,
            deploy=lambda *_: None, probe=lambda: {"smoke_ok": True}, rollback=lambda *_: None,
        )
        rollbacks = []
        with pytest.raises(RollbackTriggered, match="gate failed"):
            manager.promote(
                DeploymentStage.SHADOW, IMAGE_B, migrate=lambda: None,
                deploy=lambda *_: None, probe=lambda: {},
                rollback=lambda image, stage: rollbacks.append((image, stage)),
            )
        state = manager.load()
        assert rollbacks == [(IMAGE_A, DeploymentStage.REPLAY)]
        assert state.image == IMAGE_A
        assert state.failed_candidate == IMAGE_B
        assert state.rollback_at

    def test_rollout_constructor_and_initial_stage_validation(self, tmp_path: Path):
        with pytest.raises(ValueError, match="positive"):
            RolloutManager(tmp_path / "state.json", required_healthy_checks=0)
        manager = RolloutManager(tmp_path / "state.json")
        with pytest.raises(ValueError, match="begin in replay"):
            manager.promote(
                DeploymentStage.SHADOW, IMAGE_A, migrate=lambda: None,
                deploy=lambda *_: None, probe=_healthy, rollback=lambda *_: None,
            )


class TestLatencyDeploymentGates:
    def test_production_can_follow_replay_without_paper_trading(self, tmp_path, monkeypatch):
        monkeypatch.setattr('src.deployment.latency_gates.time.time', lambda: 1000)
        sample = evidence()
        budgets = LatencyBudgets.calibrate(sample, now=1000)
        manager = RolloutManager(tmp_path / 'state.json', required_healthy_checks=1)
        manager.promote(DeploymentStage.REPLAY, IMAGE_A, migrate=Mock(), deploy=Mock(),
                        probe=lambda: {'smoke_ok': True}, rollback=Mock())
        deploy, rollback = Mock(), Mock()

        state = manager.promote(DeploymentStage.PRODUCTION, IMAGE_B,
                                migrate=Mock(), deploy=deploy, probe=lambda: sample, rollback=rollback,
                                latency_policy=LatencyValidationPolicy(), latency_budgets=budgets)

        assert state.stage == 'production'
        assert manager.load() == state
        deploy.assert_called_once_with(IMAGE_B, DeploymentStage.PRODUCTION)
        rollback.assert_not_called()

    def test_calibration_uses_measurements_with_opportunity_headroom(self):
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
    def test_each_gate_rejects_bad_or_missing_evidence(self, path, value):
        sample = evidence()
        policy = LatencyBudgets.calibrate(sample, now=1000)
        item = sample
        for key in path[:-1]:
            item = item[key]
        item[path[-1]] = value
        assert policy.failures(sample, now=1000)

    @pytest.mark.parametrize('change', ['short_lifetime', 'bad_markout', 'missing_clock', 'missing_samples', 'incomplete'])
    def test_calibration_cannot_bless_an_unviable_baseline(self, change):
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

    def test_production_cannot_skip_latency_gate_before_deploy(self, tmp_path):
        manager = RolloutManager(tmp_path / 'state.json')
        from src.deployment.rollout import RolloutState
        manager._write(RolloutState(stage='shadow', image='old'))
        deploy = Mock()
        with pytest.raises(ValueError, match='calibrated'):
            manager.promote(DeploymentStage.PRODUCTION, 'image@sha256:' + 'a' * 64,
                            migrate=Mock(), deploy=deploy, probe=Mock(), rollback=Mock())
        deploy.assert_not_called()

    @pytest.mark.parametrize("previous_stage", [DeploymentStage.SHADOW, "tiny_production"])
    def test_budget_failure_triggers_existing_rollback(self, tmp_path, monkeypatch, previous_stage):
        monkeypatch.setattr('src.deployment.latency_gates.time.time', lambda: 1000)
        sample = evidence()
        budgets = LatencyBudgets.calibrate(sample, now=1000)
        manager = RolloutManager(tmp_path / 'state.json', required_healthy_checks=1)
        from src.deployment.rollout import RolloutState
        manager._write(RolloutState(stage=previous_stage, image='old'))
        sample['execution_quality']['cancellation_latency_ms']['p95'] = 10000
        rollback = Mock()
        with pytest.raises(RollbackTriggered, match='cancellation'):
            manager.promote(DeploymentStage.PRODUCTION, 'image@sha256:' + 'a' * 64,
                            migrate=Mock(), deploy=Mock(), probe=lambda: sample, rollback=rollback,
                            latency_policy=LatencyValidationPolicy(), latency_budgets=budgets)
        rollback.assert_called_once_with('old', previous_stage)
        assert manager.load().stage == previous_stage

    def test_release_stops_on_failed_frontend_check(self, tmp_path, monkeypatch):
        from scripts import build_local_release as release
        monkeypatch.setattr(release.shutil, 'which', lambda _: 'npm')
        run = Mock(side_effect=[None, subprocess.CalledProcessError(1, 'npm test')])
        monkeypatch.setattr(release.subprocess, 'run', run)
        with pytest.raises(subprocess.CalledProcessError):
            release.verify_dashboard(tmp_path)
        assert [call.args[0] for call in run.call_args_list] == [['npm', 'ci'], ['npm', 'test']]


def clock(ms):
    return {'monotonic_ns': int(ms * 1e6), 'wall_time': 1000 + ms / 1000}


def context():
    return dict(signal_id='signal', clock_session_id='process', run_id='run', mode='live',
                received=clock(0), decision_completed=clock(3),
                book_timeline_start='sse_receipt', fair_probability=.65,
                intended_quantity=10, approved_entry_price_cents=52)


def event(stage, at=4, **details):
    return dict(event_id=f'{stage}:{at}', signal_id='signal', stage=stage,
                client_order_id='order', clock_session_id='process', observed=clock(at), **details)


def fill(at=10, size=10, fill_id='fill', **details):
    return event('fill_processed', at, fill_id=fill_id, quantity=size, price_cents=52,
                 received=clock(at), book_evidence={'coverage_through': clock(at + 1)}, **details)


def report(rows, ctx=None):
    return build_latency_report([ctx or context()], rows)


class TestLatencyEvidence:
    """Offline race classification, crash recovery, and original-price regressions."""

    @pytest.mark.parametrize('at,expected', [(9, 'filled_before_gap'), (11, 'filled_after_gap'), (10, 'uncertain')])
    def test_fill_vs_gap_uses_boundary_not_processing_order(self, at, expected):
        gap = event('gap_closed', 20, boundary=clock(10), exchange_ts_ms=500)
        result = report([fill(at, exchange_ts_ms=499), gap])
        assert result['orders'][0]['outcome'] == expected
        assert result['orders'][0]['fills'][0]['exchange_ordering'] == 'before_gap'

    def test_partial_fills_straddle_gap_and_duplicate_evidence_is_idempotent(self):
        rows = [event('order_queued', approved_quantity=10), fill(9, 4, 'a'),
                event('gap_closed', boundary=clock(10)), fill(11, 6, 'b')]
        result = report(rows + deepcopy(rows))
        assert result['orders'][0]['outcome'] == 'mixed_partial_fills'
        assert result['orders'][0]['filled_quantity'] == 10
        assert result['latency_ms']['alert_to_first_fill']['p95'] == 9
        assert result['latency_ms']['alert_to_final_fill']['p95'] == 11
        assert result['observed_order_fill_rate'] == 1

    def test_ack_is_not_fill_and_unknown_submission_is_not_unfilled(self):
        rows = [event('http_attempt_prepared'), event('http_response_received', attempt=1)]
        assert report(rows)['orders'][0]['outcome'] == 'uncertain'
        rows.append(event('order_terminal', terminal_reconciled=True, filled_quantity=0))
        assert report(rows)['orders'][0]['outcome'] == 'unfilled'

    @pytest.mark.parametrize('change', ['restart', 'missing_receipt', 'partial_baseline', 'disconnect', 'missing_coverage'])
    def test_missing_evidence_cannot_claim_race_won(self, change):
        ctx, f = context(), fill()
        rows = [f]
        if change == 'restart': f['clock_session_id'] = 'new-process'
        elif change == 'missing_receipt': f['received'] = None
        elif change == 'partial_baseline': ctx['book_timeline_start'] = 'decision'
        elif change == 'disconnect': rows.append(event('book_timeline_uncertain'))
        elif change == 'missing_coverage': f.pop('book_evidence')
        result = report(rows, ctx)
        assert result['orders'][0]['outcome'] == 'uncertain'
        if change in {'restart', 'missing_receipt'}:
            assert result['latency_ms']['alert_to_first_fill']['samples'] == 0

    def test_atomic_fill_embedded_gap_survives_missing_async_publication(self):
        f = fill(11)
        f['book_evidence']['gap'] = event('gap_closed', boundary=clock(10))
        assert report([f])['orders'][0]['outcome'] == 'filled_after_gap'

    def test_retry_latency_and_fill_before_ack_are_independent(self):
        rows = [event('order_queued', 4), event('http_attempt_started', 6, attempt=1),
                event('http_attempt_failed', 7, attempt=1),
                event('http_attempt_started', 8, attempt=2), fill(9),
                event('http_response_received', 12, attempt=2)]
        result = report(rows)
        assert result['orders'][0]['outcome'] == 'filled_before_gap'
        assert result['latency_ms']['queue_to_http']['p50'] == 2
        assert result['latency_ms']['attempt_to_response']['p50'] == 4
        assert result['latency_ms']['alert_to_first_fill']['p50'] == 9
        assert distribution([]) == dict(samples=0, p50=None, p95=None, p99=None)
        assert distribution(range(1, 101)) == dict(samples=100, p50=50, p95=95, p99=99)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('crash_step', TransactionalLedger.COMMIT_STEPS)
    async def test_fill_and_latency_evidence_commit_atomically_after_restart(self, tmp_path, crash_step):
        url = f'sqlite+aiosqlite:///{(tmp_path / "ledger.db").as_posix()}'
        ledger = TransactionalLedger(url)
        await ledger.initialize()
        args = fill_arguments()
        args['order']['execution_context'] = {'latency_signal': context()}
        args['latency_event'] = fill(size=2)
        def crash(step):
            if step == crash_step:
                raise RuntimeError('injected crash')
        with pytest.raises(RuntimeError, match='injected crash'):
            await ledger.commit_fill(**args, failure_injector=crash)
        assert await ledger.latency_evidence() == ([], [])
        await ledger.close()
        ledger = TransactionalLedger(url)
        await ledger.initialize()
        try:
            assert await ledger.commit_fill(**args)
            assert not await ledger.commit_fill(**args)
            await ledger.record_latency(args['latency_event'], context())
            signals, events = await ledger.latency_evidence(run_id='run')
            assert len(signals) == len(events) == 1
            assert events[0]['fill_id'] == 'fill'
            assert await ledger.latency_evidence(run_id='other') == ([], [])
            command = [sys.executable, 'scripts/latency_report.py', '--database-url', url, '--run-id', 'run']
            if crash_step == 'processed':
                result = subprocess.run(command, capture_output=True, text=True, timeout=20)
                assert result.returncode == 0, result.stderr
                assert json.loads(result.stdout)['orders'][0]['filled_quantity'] == 2
        finally:
            await ledger.close()

    @pytest.mark.asyncio
    async def test_prepare_intent_is_durable_before_validation_and_preserves_price_on_retries(self):
        from src.kalshi.async_client import KalshiAsyncClient
        t = tracker(ledger=SimpleNamespace(record_latency=AsyncMock()))
        ctx = begin(t)
        t.bind_order(ctx, 'order', quantity=10, price=52)
        client = make_kalshi_client()
        # Orders are routed by the market's shard; give it one without a REST read.
        client.remember_market_shard({'ticker': 'TEST', 'exchange_index': 0})
        client.latency_tracker = t
        client._blocked_order_result = Mock(return_value=None)
        client._update_activity = Mock()
        client._closing = False
        async def validate(request):
            assert t.ledger.record_latency.await_count >= 1
            assert request['price'] == 52
        client.order_submission_validator = validate
        response = SimpleNamespace(to_dict=lambda: {'order_id': 'e'})
        client.client = SimpleNamespace(create_order_v2=AsyncMock(side_effect=[RuntimeError('retry'), response]))
        async def run(operation, **kwargs):
            with pytest.raises(RuntimeError): await operation()
            return await operation()
        client._execute_with_rate_limit = run
        await client.create_order(ticker='TEST', side='yes', action='buy', count=10,
                                  yes_price=52, client_order_id='order', time_in_force='immediate_or_cancel')
        calls = client.client.create_order_v2.await_args_list
        assert calls[0].kwargs == calls[1].kwargs
        assert calls[0].kwargs['time_in_force'] == 'immediate_or_cancel'
        assert t.ledger.record_latency.await_count == 2

    @pytest.mark.asyncio
    async def test_upward_ask_does_not_reprice_ranked_candidate_and_lower_ask_keeps_limit(self):
        bot = _bot()
        bot._resolve_fresh_pinnacle_price = AsyncMock(return_value=.8)
        bot._validate_entry_orderbook = Mock(return_value=True)
        opportunity = SimpleNamespace(ticker='HOME', side='yes', price=45, size=2, execution={})
        bot.orderbook_manager.get_best_bid_ask.return_value = (40, 46)
        assert await bot._revalidate_selective_opportunity(opportunity) is None
        bot.orderbook_manager.get_best_bid_ask.return_value = (40, 44)
        from unittest.mock import patch
        with patch('src.utils.liquidity_filter.check_market_liquidity_and_fees', return_value=(True, 'ok')):
            result = await bot._revalidate_selective_opportunity(opportunity)
        assert result['price'] == 45 and result['size'] <= 2

    @pytest.mark.asyncio
    async def test_executor_rejects_higher_than_original_price_before_reserving(self):
        executor = await _executor()
        try:
            result = await executor.execute_trade(ticker='TEST', side='yes', action='buy',
                price=53, size=10, edge=.1, sizing_edge=.1, execution_context={'latency_signal': context()})
            assert result is None
            assert await executor.position_manager.get_pending_orders() == []
        finally:
            await executor.ledger.close()

    def test_latency_policy_shadow_and_live_require_distinct_evidence(self):
        policy = LatencyValidationPolicy(min_signals=1, min_fill_samples=1, max_alert_to_fill_p95_ms=15)
        live = report([fill()])
        live['mode'] = 'live'
        assert policy.accepts(live, DeploymentStage.PRODUCTION)
        for key, value in [('incomplete_signals', 1), ('dropped_events', 1), ('mode', 'shadow')]:
            bad = {**live, key: value}
            assert not policy.accepts(bad, DeploymentStage.PRODUCTION)
        shadow = report([event('shadow_order')])
        shadow['mode'] = 'shadow'
        assert policy.accepts(shadow, DeploymentStage.SHADOW)
        assert not policy.accepts(shadow, DeploymentStage.PRODUCTION)

    def test_rollout_rolls_back_when_latency_evidence_missing(self, tmp_path):
        manager = RolloutManager(tmp_path / 'state.json', required_healthy_checks=1)
        image = 'registry.example/bot@sha256:' + 'a' * 64
        manager.promote(DeploymentStage.REPLAY, image, migrate=lambda: None, deploy=lambda *a: None,
                        probe=lambda: {'smoke_ok': True}, rollback=lambda *a: None)
        rollback = Mock()
        with pytest.raises(RollbackTriggered, match='latency evidence'):
            manager.promote(DeploymentStage.SHADOW, image, migrate=lambda: None, deploy=lambda *a: None,
                            probe=lambda: {'ready': True, 'reconciliation': {'status': 'completed'}},
                            rollback=rollback, latency_policy=LatencyValidationPolicy())
        rollback.assert_called_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('side', ['yes', 'no'])
    @pytest.mark.parametrize('gap_first', [False, True])
    async def test_alert_book_fill_terminal_and_restart_report_end_to_end(self, tmp_path, side, gap_first):
        from tests.strategy.executor.reconciliation_helpers import _executor as filled_executor, _fill
        ledger = TransactionalLedger(f'sqlite+aiosqlite:///{(tmp_path / "evidence.db").as_posix()}')
        await ledger.initialize()
        t = tracker(ledger=ledger, mode='live', run_id='live-run')
        t.on_orderbook_update(snapshot())
        received = timestamp()
        alert = alert_context({'id': 'event', 'received_at': received['wall_time'],
                               'alert_received_monotonic_ns': received['monotonic_ns']})
        ctx = t.begin(alert, ticker='TEST', side=side, fair_prob=.65, size=10, price=52,
                      receipt_book=t.book_at('TEST', side, received))
        executor, _, metadata = await filled_executor(side=side)
        executor.ledger = ledger
        executor.latency_tracker = t
        metadata['execution_context'] = {'latency_signal': ctx}
        executor._store_order_metadata('client-1', metadata)
        t.bind_order(ctx, 'client-1', quantity=10, price=52)
        await ledger.record_order(metadata)
        executor._note_terminal_order(metadata, {'fill_count_fp': '5.00'}, 'canceled')
        if gap_first:
            apply(t, snapshot(2, yes=64 if side == 'yes' else 34, no=34 if side == 'yes' else 64))
        update = {'msg': _fill(metadata), '_latency_received': timestamp()}
        await executor.handle_fill_update(update)
        await executor.handle_fill_update(update)
        # No background publisher has run: the committed fill still carries the
        # complete book evidence, and partial IOC finalization is durable.
        signals, events = await ledger.latency_evidence(run_id='live-run')
        result = build_latency_report(signals, events)
        expected = 'filled_after_gap' if gap_first else 'filled_before_gap'
        assert result['orders'][0]['outcome'] == expected
        assert result['orders'][0]['finalized']
        assert result['orders'][0]['filled_quantity'] == 5
        await t.start()
        await t.stop()
        await ledger.close()
        reopened = TransactionalLedger(ledger.database_url)
        try:
            signals, events = await reopened.latency_evidence(run_id='live-run')
            final = build_latency_report(signals, events)
            assert final['orders'][0]['outcome'] == expected
            assert final['latency_ms']['alert_to_first_fill']['samples'] == 1
            # Deterministic serialized evidence replay produces identical reports.
            assert final == build_latency_report(json.loads(json.dumps(signals, default=str)),
                                                 json.loads(json.dumps(events)))
        finally:
            await reopened.close()

    @pytest.mark.asyncio
    async def test_prepare_persistence_failure_prevents_unrecorded_sdk_submission(self):
        from src.kalshi.async_client import KalshiAsyncClient
        t = tracker(ledger=SimpleNamespace(record_latency=AsyncMock(side_effect=RuntimeError('disk unavailable'))))
        ctx = begin(t)
        t.bind_order(ctx, 'order', quantity=10, price=52)
        client = make_kalshi_client()
        # Orders are routed by the market's shard; give it one without a REST read.
        client.remember_market_shard({'ticker': 'TEST', 'exchange_index': 0})
        client.latency_tracker = t
        client._blocked_order_result = Mock(return_value=None)
        client._update_activity = Mock()
        client.client = SimpleNamespace(create_order_v2=AsyncMock())
        async def execute(operation, **kwargs): return await operation()
        client._execute_with_rate_limit = execute
        result = await client.create_order(ticker='TEST', side='yes', action='buy', count=10,
            yes_price=52, client_order_id='order', time_in_force='immediate_or_cancel')
        assert result == {'error': 'latency_intent_persistence_failed', 'not_submitted': True}
        client.client.create_order_v2.assert_not_awaited()
