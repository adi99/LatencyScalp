"""Offline race classification, crash recovery, and original-price regressions."""

from copy import deepcopy
import json
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.storage import TransactionalLedger
from src.strategy.latency_report import build_latency_report, distribution
from src.deployment.rollout import DeploymentStage, LatencyValidationPolicy, RolloutManager, RollbackTriggered
from tests.test_transactional_ledger import fill_arguments
from tests.test_latency_tracker import tracker, begin, apply, snapshot
from tests.test_main_orchestration import _bot
from tests.test_unsent_order_cleanup import _executor
from src.strategy.latency_tracker import alert_context, timestamp
from tests.factories import make_kalshi_client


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


@pytest.mark.parametrize('at,expected', [(9, 'filled_before_gap'), (11, 'filled_after_gap'), (10, 'uncertain')])
def test_fill_vs_gap_uses_boundary_not_processing_order(at, expected):
    gap = event('gap_closed', 20, boundary=clock(10), exchange_ts_ms=500)
    result = report([fill(at, exchange_ts_ms=499), gap])
    assert result['orders'][0]['outcome'] == expected
    assert result['orders'][0]['fills'][0]['exchange_ordering'] == 'before_gap'


def test_partial_fills_straddle_gap_and_duplicate_evidence_is_idempotent():
    rows = [event('order_queued', approved_quantity=10), fill(9, 4, 'a'),
            event('gap_closed', boundary=clock(10)), fill(11, 6, 'b')]
    result = report(rows + deepcopy(rows))
    assert result['orders'][0]['outcome'] == 'mixed_partial_fills'
    assert result['orders'][0]['filled_quantity'] == 10
    assert result['latency_ms']['alert_to_first_fill']['p95'] == 9
    assert result['latency_ms']['alert_to_final_fill']['p95'] == 11
    assert result['observed_order_fill_rate'] == 1


def test_ack_is_not_fill_and_unknown_submission_is_not_unfilled():
    rows = [event('http_attempt_prepared'), event('http_response_received', attempt=1)]
    assert report(rows)['orders'][0]['outcome'] == 'uncertain'
    rows.append(event('order_terminal', terminal_reconciled=True, filled_quantity=0))
    assert report(rows)['orders'][0]['outcome'] == 'unfilled'


@pytest.mark.parametrize('change', ['restart', 'missing_receipt', 'partial_baseline', 'disconnect', 'missing_coverage'])
def test_missing_evidence_cannot_claim_race_won(change):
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


def test_atomic_fill_embedded_gap_survives_missing_async_publication():
    f = fill(11)
    f['book_evidence']['gap'] = event('gap_closed', boundary=clock(10))
    assert report([f])['orders'][0]['outcome'] == 'filled_after_gap'


def test_retry_latency_and_fill_before_ack_are_independent():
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
async def test_fill_and_latency_evidence_commit_atomically_after_restart(tmp_path, crash_step):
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
async def test_prepare_intent_is_durable_before_validation_and_preserves_price_on_retries():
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
async def test_upward_ask_does_not_reprice_ranked_candidate_and_lower_ask_keeps_limit():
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
async def test_executor_rejects_higher_than_original_price_before_reserving():
    executor = await _executor()
    try:
        result = await executor.execute_trade(ticker='TEST', side='yes', action='buy',
            price=53, size=10, edge=.1, sizing_edge=.1, execution_context={'latency_signal': context()})
        assert result is None
        assert await executor.position_manager.get_pending_orders() == []
    finally:
        await executor.ledger.close()


def test_latency_policy_shadow_and_live_require_distinct_evidence():
    policy = LatencyValidationPolicy(min_signals=1, min_fill_samples=1, max_alert_to_fill_p95_ms=15)
    live = report([fill()])
    live['mode'] = 'live'
    assert policy.accepts(live, DeploymentStage.TINY_PRODUCTION)
    for key, value in [('incomplete_signals', 1), ('dropped_events', 1), ('mode', 'shadow')]:
        bad = {**live, key: value}
        assert not policy.accepts(bad, DeploymentStage.TINY_PRODUCTION)
    shadow = report([event('shadow_order')])
    shadow['mode'] = 'shadow'
    assert policy.accepts(shadow, DeploymentStage.SHADOW)
    assert not policy.accepts(shadow, DeploymentStage.TINY_PRODUCTION)


def test_rollout_rolls_back_when_latency_evidence_missing(tmp_path):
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
async def test_alert_book_fill_terminal_and_restart_report_end_to_end(tmp_path, side, gap_first):
    from tests.test_terminal_order_reconciliation import _executor as filled_executor, _fill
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
async def test_prepare_persistence_failure_prevents_unrecorded_sdk_submission():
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
