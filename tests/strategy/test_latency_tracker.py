"""LatencyTracker on Kalshi."""
import time
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.pinnacle.sse import PinnoddsSSEClient
from src.strategy.latency_tracker import alert_context, timestamp
from tests.factories import make_kalshi_client
from tests.main.orchestration_helpers import _bot
from tests.strategy.executor.reconciliation_helpers import _executor, _fill
from tests.storage.ledger_helpers import _executor_unsent_order_cleanup as _queue_executor
from tests.strategy.latency_tracker_helpers import apply, begin, delta, snapshot, tracker
from src.storage.ledger import TransactionalLedger


class TestLatencyTracker:
    """Offline timing boundaries and accepted-book correlation regressions."""

    def test_original_alert_and_odds_version_survive_refresh_and_order_binding(self):
        t = tracker()
        context = begin(t)
        original = deepcopy(context)
        t.bind_order(context, 'order', quantity=5, price=53)
        t.refresh(context, {'id': 'event', 'moneyline': {'home': -250}, 'alert_id': 'new'}, .7)
        assert context == original
        assert t.snapshot(context['signal_id'])['context']['alert_id'] == 'original'
        assert t.by_order['order'] == context['signal_id']
        assert t.events[-1]['verified_alert']['odds_version'] != context['odds_version']
        assert t.events[-2]['approved_quantity'] == 5

    @pytest.mark.parametrize('side', ['yes', 'no'])
    def test_first_gap_and_convergence_are_distinct_and_side_specific(self, side):
        t = tracker()
        context = begin(t, side=side)
        # For NO the internal manager stores reciprocal bid prices; its accessor
        # exposes prices in the selected contract's space.
        if side == 'yes':
            apply(t, snapshot(2, yes=60, no=38))
        else:
            apply(t, snapshot(2, yes=38, no=60))
        state = t.snapshot(context['signal_id'])
        assert 'gap_closed' in state['milestones']
        assert 'converged' not in state['milestones']
        if side == 'yes':
            update = snapshot(3, yes=64, no=34)
        else:
            update = snapshot(3, yes=34, no=64)
        apply(t, update)
        apply(t, snapshot(4, yes=64 if side == 'yes' else 34,
                          no=34 if side == 'yes' else 64))
        milestones = [e for e in t.events if e['stage'] in ('gap_closed', 'converged')]
        assert [e['stage'] for e in milestones] == ['gap_closed', 'converged']
        assert milestones[-1]['bid'] == 64
        assert milestones[-1]['seq'] == 3

    @pytest.mark.parametrize('failure', ['gap', 'disconnect'])
    def test_gaps_and_disconnects_invalidate_comparisons_across_resnapshot(self, failure):
        t = tracker()
        context = begin(t)
        if failure == 'gap':
            apply(t, delta(3, 64))
        else:
            t.books.mark_stream_down()
            t.on_disconnect()
        apply(t, snapshot(4, yes=64, no=34))
        state = t.snapshot(context['signal_id'])
        assert state['uncertain']
        assert state['milestones'] == {}

    def test_rejected_delta_cannot_become_a_price_observation(self):
        t = tracker()
        context = begin(t)
        update = delta(2, 64, side='invalid')
        apply(t, update)
        assert len(t.snapshot(context['signal_id'])['book_updates']) == 1
        # A malformed delta now invalidates the book. Keep that uncertainty boundary
        # in history without recording a price observation or a convergence event.
        assert not t.books.is_ready('TEST')
        assert len(t.book_history) == 1
        assert t.book_history[0]['uncertain_reason'] == 'book_unready_or_sequence_gap'
        assert 'bid' not in t.book_history[0] and 'ask' not in t.book_history[0]
        assert t.snapshot(context['signal_id'])['uncertain']
        assert not t.snapshot(context['signal_id'])['milestones']

    def test_predecision_update_retains_its_original_observation_time(self):
        t = tracker()
        receipt = timestamp()
        alert = alert_context({'id': 'event'})
        alert['handler_received'] = receipt
        apply(t, snapshot(2, yes=64, no=34))
        observation = t.book_history[-1]['boundary']
        context = t.begin(alert, ticker='TEST', side='yes', fair_prob=.65, size=10, price=52,
                          receipt_book={'bid': 50, 'ask': 52, 'ready': True,
                                        'observed': receipt, 'bid_depth': 100})
        state = t.snapshot(context['signal_id'])
        assert state['milestones']['converged'] == observation
        assert observation['monotonic_ns'] < context['decision_completed']['monotonic_ns']

    def test_disconnect_during_decision_marks_new_signal_uncertain(self):
        t = tracker()
        alert = alert_context({'id': 'event'})
        alert['handler_received'] = timestamp()
        t.on_disconnect()
        apply(t, snapshot(2))
        context = t.begin(alert, ticker='TEST', side='yes', fair_prob=.65, size=10, price=52)
        assert t.snapshot(context['signal_id'])['uncertain']

    def test_tracking_queue_and_history_are_bounded_and_ttl_releases_order_links(self, monkeypatch):
        t = tracker(max_signals=2, max_events=3, queue_size=2, ttl_seconds=1)
        first = begin(t)
        t.bind_order(first, 'order', quantity=10, price=52)
        begin(t)
        begin(t)
        assert len(t.signals) == 2 and 'order' not in t.by_order
        assert len(t.events) == 3 and t.queue.qsize() == 2 and t.dropped_events > 0
        monkeypatch.setattr('src.strategy.latency_tracker.time.monotonic_ns', lambda: 10**30)
        t.expire()
        assert not t.signals and not t.by_ticker

    @pytest.mark.asyncio
    async def test_publication_uses_single_worker_and_retains_boundary_clocks(self):
        recorder = SimpleNamespace(capture=AsyncMock())
        t = tracker(recorder=recorder)
        begin(t)
        await t.start()
        await t.stop()
        recorder.capture.assert_awaited()
        assert recorder.capture.await_args.kwargs['payload']['stage'] == 'decision_completed'
        assert t.worker is None

    @pytest.mark.asyncio
    async def test_actual_http_attempts_are_after_waits_and_validation_and_include_retries(self):
        t = tracker()
        context = begin(t)
        t.bind_order(context, 'order', quantity=10, price=52)
        client = make_kalshi_client()
        client.latency_tracker = t
        client._blocked_order_result = Mock(return_value=None)
        client._update_activity = Mock()
        client._closing = False
        response = SimpleNamespace(to_dict=lambda: {'order_id': 'exchange'})
        client.client = SimpleNamespace(create_order_v2=AsyncMock(side_effect=[RuntimeError('retry'), response]))
        client.remember_market_shard({'ticker': 'TEST', 'exchange_index': 0})
        order = []

        async def validate(_request):
            order.append('validated')

        async def execute(operation, **kwargs):
            order.append('token_wait_completed')
            assert not any(e['stage'] == 'http_attempt_started' for e in t.events)
            try:
                await operation()
            except RuntimeError:
                pass
            return await operation()

        client.order_submission_validator = validate
        client._execute_with_rate_limit = execute
        result = await client.create_order(ticker='TEST', side='yes', action='buy', count=10,
                                           yes_price=52, client_order_id='order',
                                           time_in_force='immediate_or_cancel')
        assert result['order_id'] == 'exchange'
        assert order == ['token_wait_completed', 'validated', 'validated']
        events = [e for e in t.events if e['stage'].startswith('http_')]
        assert [(e['stage'], e['attempt']) for e in events] == [
            ('http_attempt_started', 1), ('http_attempt_failed', 1),
            ('http_attempt_started', 2), ('http_response_received', 2)]

    @pytest.mark.asyncio
    async def test_fill_receipt_and_exchange_time_are_separate_and_duplicates_ignored(self):
        executor, _, metadata = await _executor()
        t = tracker()
        context = begin(t)
        t.bind_order(context, 'client-1', quantity=10, price=50)
        executor.latency_tracker = t
        metadata['execution_context'] = {'latency_signal': context}
        update = {'msg': {**_fill(metadata), 'ts_ms': 1671899397000},
                  '_latency_received': {'wall_time': 1001, 'monotonic_ns': 12345}}
        await executor.handle_fill_update(update)
        await executor.handle_fill_update(update)
        events = [e for e in t.events if e['stage'] == 'fill_processed']
        assert len(events) == 1
        assert events[0]['received']['monotonic_ns'] == 12345
        assert events[0]['exchange_timestamp'] == 1671899397

    def test_sse_identity_and_monotonic_receipt_survive_cached_event(self):
        feed = PinnoddsSSEClient('https://test.example/odds-drop', 'test')
        # Untimestamped events are rejected as stale; supply the source time.
        event = {'event_id': 1, 'sport_id': 4, 'home': 'A', 'away': 'B',
                 'starts': '2026-10-02T00:00:00Z', 'alerted': time.time(),
                 'periods': {'num_0': {'money_line': {'home': 2, 'away': 2}}}}
        message = feed._adapt_to_pipeline_messages(event)[0]
        cached = feed.get_latest_pipeline_event('1', max_age_seconds=10)
        assert cached['alert_id'] == message['alert_id']
        assert cached['alert_received_monotonic_ns'] == message['alert_received_monotonic_ns']
        assert message['alert_received_monotonic_ns'] > 0

    def test_book_at_receipt_uses_last_applied_book_and_not_a_later_update(self):
        t = tracker()
        t.on_orderbook_update(snapshot())
        received = timestamp()
        apply(t, snapshot(2, yes=64, no=34))
        book = t.book_at('TEST', 'yes', received)
        assert (book['bid'], book['ask'], book['seq']) == (50, 52, 1)
        context = t.begin({**alert_context({'id': 'event'}), 'received': received},
                          ticker='TEST', side='yes', fair_prob=.65, size=10, price=52,
                          receipt_book=book)
        assert context['book_timeline_start'] == 'sse_receipt'
        assert t.snapshot(context['signal_id'])['milestones']['converged'] == t.book_history[-1]['boundary']

    def test_evicted_predecision_history_marks_comparison_uncertain(self):
        t = tracker(max_events=2)
        alert = alert_context({'id': 'event'})
        alert['handler_received'] = timestamp()
        for seq in range(2, 6):
            apply(t, snapshot(seq))
        context = t.begin(alert, ticker='TEST', side='yes', fair_prob=.65, size=10, price=52)
        assert t.snapshot(context['signal_id'])['uncertain']

    @pytest.mark.asyncio
    async def test_queue_metadata_and_reservation_retain_original_signal(self):
        e = await _queue_executor()
        t = tracker()
        e.latency_tracker = t
        context = begin(t)
        try:
            order_id = await e.execute_trade(
                ticker='TEST', side='yes', action='buy', price=52, size=10,
                edge=.1, sizing_edge=.1, execution_context={'latency_signal': context},
            )
            assert order_id
            assert e.trade_metadata[order_id]['execution_context']['latency_signal'] == context
            pending = await e.position_manager.get_pending_orders()
            assert pending[0]['risk_context']['latency_signal']['signal_id'] == context['signal_id']
            queued = e.order_queue.get_nowait()
            assert queued['execution_context']['latency_signal']['alert_id'] == 'original'
            assert t.by_order[order_id] == context['signal_id']
        finally:
            await e.ledger.close()

    @pytest.mark.asyncio
    async def test_ranked_revalidation_keeps_original_signal_context(self):
        bot = _bot()
        context = begin(tracker())
        opportunity = SimpleNamespace(ticker='HOME', side='yes', action='buy',
                                      execution={'risk_context': {'latency_signal': context}})
        bot.opportunity_scorer = SimpleNamespace(
            pop_best_opportunities=Mock(return_value=[opportunity]),
            get_best_opportunities=Mock(return_value=[]),
            should_execute=Mock(return_value=True))
        bot._revalidate_selective_opportunity = AsyncMock(return_value={
            'price': 52, 'size': 5, 'edge': .1, 'sizing_edge': .1,
            'pinnacle_price': .7, 'kalshi_price': .53})
        # No logging branch is needed for this propagation assertion.
        bot.executor.execute_trade.return_value = None
        await bot._flush_selective_opportunities()
        execution = bot.executor.execute_trade.await_args.kwargs
        assert execution['execution_context']['latency_signal'] == context
        assert execution['price'] == 52
        assert context['approved_entry_price_cents'] == 52


# --- Published Kalshi quotes ---------------------------------------------------


def _quotes(t):
    events = []
    while not t.queue.empty():
        events.append(t.queue.get_nowait()[0])
    return [e for e in events if e['stage'] == 'book_quote']


def test_each_changed_quote_is_published_once_outside_the_event_window():
    t = tracker()
    context = begin(t)
    signal = context['signal_id']
    apply(t, delta(2, 51))          # bid moves 50 -> 51
    apply(t, delta(3, 51, '50.00'))  # depth only: same quote, not published again
    quotes = _quotes(t)
    assert [(q['bid'], q['ask']) for q in quotes] == [(50, 52), (51, 52)]
    assert all(q['signal_id'] == signal and q['boundary']['wall_time'] for q in quotes)
    assert not any(e['stage'] == 'book_quote' for e in t.events)  # never truncates the timing window


@pytest.mark.asyncio
async def test_published_quotes_never_mark_timing_evidence_incomplete(tmp_path):
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + (tmp_path / 'quotes.db').as_posix())
    await ledger.initialize()
    try:
        t = tracker(ledger=ledger, run_id='run')
        begin(t)
        apply(t, delta(2, 51))
        await t.start()
        await t.stop()
        assert t.persistence_failures == 0 and not t.report_incomplete
        _signals, events = await ledger.latency_evidence(run_id='run')
        assert [(e['bid'], e['ask']) for e in events if e['stage'] == 'book_quote'] == [(50, 52), (51, 52)]
    finally:
        await ledger.close()


def test_quotes_are_capped_per_signal_and_a_full_queue_only_drops_quotes():
    t = tracker(queue_size=1)
    begin(t)
    state = next(iter(t.signals.values()))
    state['quotes_published'] = t.MAX_QUOTE_EVENTS
    apply(t, delta(2, 51))
    assert _quotes(t) == []
    state['quotes_published'] = 0
    t.queue.put_nowait(({'stage': 'filler'}, None))
    apply(t, delta(3, 49, '200.00'))
    assert t.dropped_quotes >= 1 and not state.get('telemetry_incomplete')
