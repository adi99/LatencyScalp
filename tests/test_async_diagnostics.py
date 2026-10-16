import asyncio
import logging
import threading

import pytest

from src.utils.logger import (DiagnosticDispatcher, _DiagnosticQueueHandler,
                              _CorrelationFormatter, set_log_context)
from src.utils.runtime_timing import EventLoopLag
from src.pinnacle.sse import PinnoddsSSEClient
from src.strategy.latency_report import build_latency_report
from src.strategy.latency_tracker import alert_context
from tests.test_latency_breakdown import _context
from scripts.compare_latency import compare


class GatedSink(logging.Handler):
    def __init__(self):
        super().__init__()
        self.entered, self.release = threading.Event(), threading.Event()
        self.messages = []

    def emit(self, record):
        self.entered.set()
        self.release.wait(3)
        self.messages.append(self.format(record))


@pytest.mark.asyncio
async def test_slow_sink_does_not_block_loop_and_overflow_is_counted():
    dispatcher = DiagnosticDispatcher(capacity=2)
    sink = GatedSink()
    handler = _DiagnosticQueueHandler(dispatcher, [sink])
    record = logging.LogRecord('test', logging.WARNING, __file__, 1, 'message', (), None)
    try:
        handler.emit(record)
        assert await asyncio.to_thread(sink.entered.wait, 1)
        for _ in range(7):
            handler.emit(record)
        await asyncio.sleep(0)
        assert not sink.messages
        assert dispatcher.stats()['overflow'] == 5
        assert dispatcher.stats()['queued'] == 2
    finally:
        sink.release.set()
        assert await asyncio.to_thread(dispatcher.close)
    assert len(sink.messages) == 3


def test_repetitive_info_is_sampled_but_warnings_are_not():
    dispatcher = DiagnosticDispatcher(capacity=100, sample_burst=2)
    handler = _DiagnosticQueueHandler(dispatcher, [logging.NullHandler()])
    for level in (logging.INFO, logging.WARNING):
        for number in range(10):
            handler.emit(logging.LogRecord('sample', level, __file__, 1, 'value %s', (number,), None))
    assert dispatcher.close()
    assert dispatcher.stats()['sampled'] == 8
    assert dispatcher.stats()['emitted'] == 12


def test_context_tracebacks_and_redaction_survive_background_formatting():
    dispatcher = DiagnosticDispatcher()
    sink = GatedSink()
    sink.setFormatter(_CorrelationFormatter('%(message)s'))
    handler = _DiagnosticQueueHandler(dispatcher, [sink])
    set_log_context(strategy_run_id='producer')
    try:
        raise ValueError('password=hidden')
    except ValueError:
        import sys
        handler.emit(logging.LogRecord('context', logging.ERROR, __file__, 1,
                                       'api_key=secret', (), sys.exc_info()))
    set_log_context(strategy_run_id='later')
    sink.release.set()
    assert dispatcher.close()
    rendered = sink.messages[0]
    assert 'producer' in rendered and 'later' not in rendered
    assert 'Traceback' in rendered and 'ValueError' in rendered
    assert 'hidden' not in rendered and 'secret' not in rendered


def test_sink_failure_does_not_kill_listener_and_shutdown_is_bounded():
    class Broken(logging.Handler):
        def emit(self, record):
            raise OSError('broken sink')
    dispatcher = DiagnosticDispatcher()
    sink = GatedSink()
    handler = _DiagnosticQueueHandler(dispatcher, [Broken(), sink])
    record = logging.LogRecord('test', logging.WARNING, __file__, 1, 'message', (), None)
    handler.emit(record)
    assert sink.entered.wait(1)
    assert dispatcher.close(timeout=.001) is False
    sink.release.set()
    assert dispatcher.close()
    assert dispatcher.stats()['sink_errors'] == 1
    handler.emit(record)
    assert dispatcher.stats()['after_shutdown'] == 1


@pytest.mark.asyncio
async def test_callback_wait_includes_time_waiting_for_global_slot(monkeypatch):
    client = PinnoddsSSEClient(max_concurrent_callbacks=1)
    observed = []
    async def callback(data):
        observed.append(data)
    client.on_odds_update(callback)
    await client.callback_semaphore.acquire()
    await client._dispatch_message({'id': 'one'})
    await asyncio.sleep(.02)
    client.callback_semaphore.release()
    await asyncio.gather(*list(client.active_tasks))
    assert observed[0]['callback_wait_ms'] >= 10
    assert client.get_stats()['callback_wait_ms']['samples'] == 1
    context = alert_context(observed[0])
    report = build_latency_report([_context(callback_wait_ms=context['callback_wait_ms'])], [])
    assert report['latency_ms']['callback_wait']['samples'] == 1


@pytest.mark.asyncio
async def test_loop_lag_is_monotonic_and_window_is_bounded(monkeypatch):
    now = [10.]
    monitor = EventLoopLag(capacity=2)
    monkeypatch.setattr('src.utils.runtime_timing.time.monotonic', lambda: now[0])
    calls = 0
    async def sleep(interval):
        nonlocal calls
        calls += 1
        if calls > 3:
            raise asyncio.CancelledError
        now[0] += interval + .025
    monkeypatch.setattr('src.utils.runtime_timing.asyncio.sleep', sleep)
    with pytest.raises(asyncio.CancelledError):
        await monitor.run()
    assert monitor.report()['samples'] == 2
    assert monitor.report()['p99'] == pytest.approx(25)
    monitor.add(float('nan'))
    assert monitor.report()['samples'] == 2


def test_comparison_keeps_missing_samples_unknown_and_preserves_outcomes():
    baseline = {'latency_ms': {'receipt_to_decision': {'samples': 2, 'p50': 10, 'p95': 20, 'p99': 20},
                               'attempt_to_response': {'samples': 0, 'p50': 0}},
                'outcomes': {'filled_before_gap': 1}}
    candidate = {'latency_timing': {'latency_ms': {
        'receipt_to_decision': {'samples': 2, 'p50': 5, 'p95': 15, 'p99': 15},
        'attempt_to_response': {'samples': 1, 'p50': 30}}},
        'runtime_timing': {'event_loop_lag_ms': {'samples': 1, 'p50': 2}}}
    result = compare(baseline, candidate)
    assert result['candidate_minus_baseline_ms']['receipt_to_decision']['p95'] == -5
    assert result['candidate_minus_baseline_ms']['attempt_to_response']['p50'] is None
    assert result['candidate_minus_baseline_ms']['runtime.event_loop_lag_ms']['p50'] is None
    assert result['baseline']['outcomes']['filled_before_gap'] == 1
    with pytest.raises(ValueError):
        compare({}, candidate)


@pytest.mark.parametrize('value', [float('nan'), float('inf'), 0, -1])
def test_sampling_window_requires_finite_positive_value(value):
    with pytest.raises(ValueError):
        DiagnosticDispatcher(sample_window=value)
