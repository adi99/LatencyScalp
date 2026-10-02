"""Stage-by-stage latency: receipt, source, submission, fill receipt and confirmation."""

import time

import pytest

from src.strategy.latency_report import CLOCK_BASIS, CROSS_CLOCK, LATENCIES, build_latency_report, wall_elapsed
from src.strategy.latency_tracker import alert_context
from tests.test_latency_tracker import begin, tracker
from tests.test_terminal_order_reconciliation import _executor, _fill

CLOCK = 'clock-a'


def _context(**overrides):
    context = {
        'signal_id': 's1', 'clock_session_id': CLOCK, 'fair_probability': .65,
        'intended_quantity': 10, 'source_updated_at': 1000.0,
        'received': {'wall_time': 1000.2, 'monotonic_ns': 1_000_000_000},
        'decision_completed': {'wall_time': 1000.215, 'monotonic_ns': 1_015_000_000},
    }
    context.update(overrides)
    return {'signal_id': 's1', 'context': context}


def _event(stage, event_id, monotonic_ns=None, clock=CLOCK, **details):
    observed = {'wall_time': 0, 'monotonic_ns': monotonic_ns} if monotonic_ns is not None else None
    return {'event_id': event_id, 'signal_id': 's1', 'client_order_id': 'order-1', 'stage': stage,
            'clock_session_id': clock, 'observed': observed, **details}


def _latency(report, name):
    return report['latency_ms'][name]


def test_every_requested_stage_is_reported_with_its_clock_basis():
    for name in ('receipt_to_decision', 'source_to_decision', 'decision_to_submit', 'fill_to_confirmation'):
        assert name in LATENCIES and name in CLOCK_BASIS
    assert set(CROSS_CLOCK) <= set(LATENCIES)
    report = build_latency_report([], [])
    assert report['clock_skew_samples'] == {'source_to_decision': 0, 'exchange_fill_to_receipt': 0}
    assert report['clock_basis'] == CLOCK_BASIS


def test_receipt_and_source_to_decision():
    report = build_latency_report([_context()], [])
    assert _latency(report, 'receipt_to_decision') == {'samples': 1, 'p50': 15.0, 'p95': 15.0, 'p99': 15.0}
    assert _latency(report, 'source_to_decision')['p50'] == pytest.approx(215.0)


@pytest.mark.parametrize('source', [None, 'unknown', float('nan'), 0])
def test_source_to_decision_needs_a_usable_source_time(source):
    report = build_latency_report([_context(source_updated_at=source)], [])
    assert _latency(report, 'source_to_decision')['samples'] == 0
    assert report['clock_skew_samples']['source_to_decision'] == 0


def test_source_time_comes_from_the_triggering_drop_not_the_oldest_cached_outcome():
    report = build_latency_report([_context(source_updated_at=990.0, alert_source_updated_at=1000.1)], [])
    assert _latency(report, 'source_to_decision')['p50'] == pytest.approx(115.0)
    assert alert_context({'source_updated_at': 990.0,
                          'pinnodds_drop': {'source_updated_at': 1000.1}})['alert_source_updated_at'] == 1000.1
    assert alert_context({'source_updated_at': 990.0})['alert_source_updated_at'] is None
    assert alert_context({'pinnodds_drop': 'bad'})['alert_source_updated_at'] is None


def test_source_after_decision_is_counted_as_clock_skew_not_latency():
    report = build_latency_report([_context(source_updated_at=1000.5)], [])
    assert _latency(report, 'source_to_decision')['samples'] == 0
    assert report['clock_skew_samples']['source_to_decision'] == 1


def test_receipt_to_decision_requires_the_signal_clock():
    report = build_latency_report([_context(clock_session_id=None)], [])
    assert _latency(report, 'receipt_to_decision')['samples'] == 0


def test_decision_to_submit_uses_the_first_attempt_on_the_same_clock():
    events = [
        _event('order_queued', 'q', 1_016_000_000),
        _event('http_attempt_started', 'a1', 1_040_000_000, attempt=1),
        _event('http_attempt_started', 'a2', 1_090_000_000, attempt=2),
    ]
    report = build_latency_report([_context()], events)
    assert _latency(report, 'decision_to_submit')['p50'] == 25.0
    assert _latency(report, 'queue_to_http')['p50'] == 24.0


def test_fill_receipt_and_confirmation_are_measured_once_per_fill():
    received = {'wall_time': 1001.050, 'monotonic_ns': 2_000_000_000}
    events = [
        _event('fill_processed', 'f', 2_001_000_000, fill_id='fill-1', quantity=10, price_cents=52,
               received=received, exchange_timestamp=1001.0),
        _event('fill_confirmed', 'c1', 2_004_000_000, fill_id='fill-1', received=received),
        _event('fill_confirmed', 'c2', 2_009_000_000, fill_id='fill-1', received=received),  # duplicate
    ]
    report = build_latency_report([_context()], events)
    assert _latency(report, 'fill_to_confirmation') == {'samples': 1, 'p50': 4.0, 'p95': 4.0, 'p99': 4.0}
    assert _latency(report, 'exchange_fill_to_receipt')['p50'] == pytest.approx(50.0)


def test_fill_timing_without_evidence_or_with_skew_is_not_invented():
    events = [
        # REST-reconciled fill: no local receipt, no exchange time.
        _event('fill_processed', 'f1', 2_001_000_000, fill_id='rest', quantity=5, price_cents=52),
        _event('fill_confirmed', 'c1', 2_004_000_000, fill_id='rest', received=None),
        # Exchange clock ahead of ours.
        _event('fill_processed', 'f2', 2_001_000_000, fill_id='ws', quantity=5, price_cents=52,
               received={'wall_time': 1001.0, 'monotonic_ns': 2_000_000_000}, exchange_timestamp=1001.2),
        # Confirmation from a different process clock cannot be compared.
        _event('fill_confirmed', 'c2', 2_004_000_000, clock='clock-b', fill_id='ws',
               received={'wall_time': 1001.0, 'monotonic_ns': 2_000_000_000}),
    ]
    report = build_latency_report([_context()], events)
    assert _latency(report, 'fill_to_confirmation')['samples'] == 0
    assert _latency(report, 'exchange_fill_to_receipt')['samples'] == 0
    assert report['clock_skew_samples']['exchange_fill_to_receipt'] == 1


@pytest.mark.parametrize('start,end,expected', [
    (1000.0, {'wall_time': 1000.25}, 250.0),
    (1000.0, {'wall_time': 999.0}, -1000.0),
    (None, {'wall_time': 1.0}, None),
    (1000.0, None, None),
    (1000.0, {'wall_time': 'x'}, None),
    (float('inf'), {'wall_time': 1.0}, None),
    (-5, {'wall_time': 1.0}, None),
])
def test_wall_elapsed(start, end, expected):
    assert wall_elapsed(start, end) == expected


@pytest.mark.asyncio
async def test_executor_records_fill_confirmation_after_the_ledger_commit():
    executor, _, metadata = await _executor()
    t = tracker()
    context = begin(t)
    t.bind_order(context, 'client-1', quantity=10, price=50)
    executor.latency_tracker = t
    metadata['execution_context'] = {'latency_signal': context}
    received = {'wall_time': time.time(), 'monotonic_ns': time.monotonic_ns()}
    update = {'msg': {**_fill(metadata), 'ts_ms': 1671899397000}, '_latency_received': received}
    await executor.handle_fill_update(update)
    await executor.handle_fill_update(update)  # duplicate delivery
    processed = [e for e in t.events if e['stage'] == 'fill_processed']
    confirmed = [e for e in t.events if e['stage'] == 'fill_confirmed']
    assert len(processed) == 1 and len(confirmed) == 1
    assert confirmed[0]['fill_id'] == processed[0]['fill_id']
    assert confirmed[0]['received'] == received
    assert confirmed[0]['observed']['monotonic_ns'] >= processed[0]['observed']['monotonic_ns']
    report = t.report()
    assert report['latency_ms']['fill_to_confirmation']['samples'] == 1
    assert report['latency_ms']['fill_to_confirmation']['p50'] >= 0
