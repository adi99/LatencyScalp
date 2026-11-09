"""LatencyTracker on Kalshi and Polymarket."""
import time
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.kalshi.websocket import KalshiOrderbookManager
from src.pinnacle.sse import PinnoddsSSEClient
from src.polymarket_venue.market_stream import PolymarketBooks
from src.polymarket_venue.orderbook_view import PolymarketOrderbookView
from src.strategy.latency_report import build_latency_report
from src.strategy.latency_tracker import LatencyTracker, alert_context, timestamp
from src.utils.liquidity_filter import FeeCalculator
from src.venues.composite import VenueOrderbookManager
from src.venues.tickers import polymarket_ticker
from tests.factories import make_kalshi_client
from tests.main.orchestration_helpers import _bot
from tests.polymarket_venue.trading_helpers import _buy, _drain
from tests.polymarket_venue.trading_helpers import accepted, trade
from tests.polymarket_venue.trading_helpers import _client
from tests.strategy.executor.reconciliation_helpers import _executor, _fill
from tests.storage.ledger_helpers import _executor_unsent_order_cleanup as _queue_executor
from tests.strategy.latency_tracker_helpers import apply, begin, delta, snapshot, tracker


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


ASSET = "a1"


PM = polymarket_ticker(ASSET)


def _book(bid="0.50", ask="0.52", ask_size="100", ts="1750000000000"):
    return {"event_type": "book", "asset_id": ASSET, "timestamp": ts,
            "bids": [{"price": bid, "size": "100"}], "asks": [{"price": ask, "size": ask_size}]}


def _change(*changes, ts="1750000000500"):
    return {"event_type": "price_change", "timestamp": ts, "price_changes": [
        {"asset_id": ASSET, "price": price, "size": size, "side": side} for price, size, side in changes]}


def _setup():
    kalshi, poly = KalshiOrderbookManager(), PolymarketBooks()
    kalshi.update_orderbook(snapshot())
    books = VenueOrderbookManager(kalshi, PolymarketOrderbookView(poly))
    tracker = LatencyTracker(books, FeeCalculator(), min_edge=.05, min_profit=.01, convergence_cents=2)
    poly.on_update(tracker.on_polymarket_book_update)
    poly.on_trade(tracker.on_polymarket_trade)
    poly.apply(_book())
    return tracker, poly


def _begin(tracker, ticker=PM, price=52):
    alert = alert_context({"id": "event", "moneyline": {"home": -200, "away": 180},
                           "alert_id": "original", "received_at": 100,
                           "alert_received_monotonic_ns": 1})
    return tracker.begin(alert, ticker=ticker, side="yes", fair_prob=.65, size=10, price=price)


def _state(tracker, context):
    return tracker.snapshot(context["signal_id"])


def _tracked_client():
    trading, gateway, now, fills, updates, errors = _client()
    trading.latency_tracker = Mock(prepare_attempt=AsyncMock())
    return trading, gateway, now, fills


def _stages(trading, name):
    return [call for call in trading.latency_tracker.stage.call_args_list if call.args[1] == name]


def _context(signal_id, ticker):
    return {"signal_id": signal_id, "ticker": ticker, "clock_session_id": "clock",
            "intended_quantity": 10, "fair_probability": .6}


def _row(signal_id, stage, ns, **extra):
    return {"event_id": f"{signal_id}-{stage}-{ns}", "signal_id": signal_id, "client_order_id": f"{signal_id}-o",
            "stage": stage, "clock_session_id": "clock",
            "observed": {"monotonic_ns": ns, "wall_time": ns / 1e9}, **extra}


class TestPolymarketLatency:
    """Latency tracking on Polymarket: book milestones, competing trades, sports delay and fills."""

    def test_books_version_each_asset_and_keep_the_exchange_timestamp(self):
        tracker, poly = _setup()
        view = tracker.books.polymarket
        assert tracker.books.book_version(PM) == view.book_version(PM) == 1
        assert view.exchange_ts_ms(PM) == "1750000000000"
        poly.apply(_change(("0.51", "100", "BUY")))
        assert tracker.books.book_version(PM) == 2 and view.exchange_ts_ms(PM) == "1750000000500"
        assert view.book_version("KXTEST") == 0 and view.exchange_ts_ms("KXTEST") is None
        assert tracker.books.book_version("TEST") == 1  # Kalshi's accepted updates

    def test_polymarket_book_updates_reach_gap_and_convergence_milestones(self):
        tracker, poly = _setup()
        context = _begin(tracker)
        assert "gap_closed" not in _state(tracker, context)["milestones"]
        # Polymarket reprices: bid 64, ask 65 leaves no edge and meets fair value.
        poly.apply(_change(("0.50", "0", "BUY"), ("0.52", "0", "SELL"), ("0.64", "100", "BUY"), ("0.65", "100", "SELL")))
        state = _state(tracker, context)
        assert {"gap_closed", "converged"} <= set(state["milestones"])
        gap = state["milestone_events"]["gap_closed"]
        assert gap["message_type"] == "polymarket_book" and gap["exchange_ts_ms"] == "1750000000500"
        assert (gap["bid"], gap["ask"]) == (64, 65)

    def test_size_pulled_at_the_polymarket_ask_is_observed_before_submission(self):
        tracker, poly = _setup()
        context = _begin(tracker)
        poly.apply(_change(("0.52", "5", "SELL")))  # same ask, only 5 of our 10 shares left
        state = _state(tracker, context)
        assert state["milestone_events"]["depth_pulled"]["ask_depth"] == 5

    def test_an_unchanged_version_is_not_a_new_observation(self):
        tracker, poly = _setup()
        context = _begin(tracker)
        before = len(_state(tracker, context)["book_updates"])
        history = len(tracker.book_history)
        tracker.on_polymarket_book_update(ASSET)  # no new update applied
        assert len(_state(tracker, context)["book_updates"]) == before
        assert len(tracker.book_history) == history

    def test_a_polymarket_disconnect_marks_only_polymarket_signals_uncertain(self):
        tracker, poly = _setup()
        pm_signal, kalshi_signal = _begin(tracker), _begin(tracker, ticker="TEST")
        poly.mark_unready()
        assert _state(tracker, pm_signal)["uncertain"]
        assert not _state(tracker, kalshi_signal)["uncertain"]
        reasons = {e.get("reason") for e in tracker.events if e["stage"] == "book_timeline_uncertain"}
        assert reasons == {"book_unready_or_stream_disconnected"}

    def test_a_kalshi_disconnect_leaves_polymarket_signals_and_history_intact(self):
        tracker, poly = _setup()
        pm_signal, kalshi_signal = _begin(tracker), _begin(tracker, ticker="TEST")
        tracker.on_disconnect()
        assert _state(tracker, kalshi_signal)["uncertain"]
        assert not _state(tracker, pm_signal)["uncertain"]
        now = timestamp()
        assert tracker.book_at("TEST", "yes", now) is None
        receipt = tracker.book_at(PM, "yes", now)
        assert (receipt["bid"], receipt["ask"]) == (50, 52)

    @pytest.mark.parametrize("trade_side,price,counted", [
        ("BUY", "0.51", True),    # a taker bought the outcome at or below our limit
        ("BUY", "0.53", False),   # above our limit
        ("SELL", "0.40", False),  # a taker sold the outcome: bought the complement
    ])
    def test_public_polymarket_trades_mark_competition(self, trade_side, price, counted):
        tracker, poly = _setup()
        context = _begin(tracker)
        poly.apply({"event_type": "last_trade_price", "asset_id": ASSET, "price": price, "side": trade_side,
                    "size": "20", "timestamp": "1750000000700", "transaction_hash": "0xabc"})
        milestones = _state(tracker, context)["milestone_events"]
        assert ("competing_trade" in milestones) is counted
        if counted:
            event = milestones["competing_trade"]
            assert (event["price_cents"], event["quantity"], event["trade_id"]) == (51, 20, "0xabc")
            assert event["exchange_ts_ms"] == "1750000000700"

    def test_competition_is_not_observed_after_submission_or_from_malformed_trades(self):
        tracker, poly = _setup()
        context = _begin(tracker)
        tracker.on_polymarket_trade({"event_type": "last_trade_price", "asset_id": ASSET, "side": "BUY", "size": "x",
                                     "price": "0.5"})
        tracker.on_polymarket_trade({"event_type": "last_trade_price", "asset_id": ASSET, "side": "?", "size": "1",
                                     "price": "0.5"})
        tracker.on_polymarket_trade({"event_type": "book", "asset_id": ASSET})
        tracker.bind_order(context, "c1", quantity=10, price=52)
        tracker.stage("c1", "http_attempt_started", attempt=1)
        poly.apply({"event_type": "last_trade_price", "asset_id": ASSET, "price": "0.52", "side": "BUY",
                    "size": "10", "timestamp": "1"})
        assert "competing_trade" not in _state(tracker, context)["milestones"]

    def test_a_failing_trade_listener_does_not_stop_the_stream(self):
        poly = PolymarketBooks()
        poly.on_trade(Mock(side_effect=RuntimeError("boom")))
        seen = []
        poly.on_trade(seen.append)
        poly.apply({"event_type": "last_trade_price", "asset_id": ASSET, "price": "0.5", "side": "BUY", "size": "1"})
        assert len(seen) == 1

    @pytest.mark.asyncio
    async def test_the_sports_delay_is_timed_until_the_user_stream_reports_the_order(self):
        trading, gateway, now, _ = _tracked_client()
        await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
        (delayed,) = _stages(trading, "order_delayed")
        assert delayed.args[0] == "c1" and delayed.kwargs["seconds_delay"] == 1
        trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "DELAYED"}})
        assert not _stages(trading, "delay_resolved")
        trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "MATCHED", "size_matched": "10"}})
        trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "MATCHED", "size_matched": "10"}})
        (resolved,) = _stages(trading, "delay_resolved")
        assert resolved.kwargs == {"status": "matched", "observed_by": "user_stream"}
        await _drain(trading)

    @pytest.mark.asyncio
    async def test_a_trade_on_a_delayed_order_ends_its_delay(self):
        trading, gateway, now, _ = _tracked_client()
        await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
        trading.handle_user_event({"type": "trade", "payload": trade("t1", "o1", status="MATCHED")})
        (resolved,) = _stages(trading, "delay_resolved")
        assert resolved.kwargs == {"status": "matched", "observed_by": "user_stream"}
        await _drain(trading)

    @pytest.mark.asyncio
    async def test_a_delay_end_found_by_polling_is_labelled_as_such(self):
        trading, gateway, now, _ = _tracked_client()
        await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
        now[0] += 1.6
        gateway.get_order = AsyncMock(return_value={"status": "LIVE", "size_matched": "0"})
        await trading.poll_once()
        (resolved,) = _stages(trading, "delay_resolved")
        assert resolved.kwargs == {"status": "live", "observed_by": "poll"}
        await _drain(trading)

    @pytest.mark.asyncio
    async def test_undelayed_orders_and_orders_without_a_tracker_record_no_delay(self):
        trading, gateway, now, _ = _tracked_client()
        await _buy(trading, gateway, accepted("o1"))
        assert not _stages(trading, "order_delayed")
        trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "MATCHED"}})
        assert not _stages(trading, "delay_resolved")
        untracked, gateway, _, _, _, _ = _client()
        await _buy(untracked, gateway, accepted("o2", status="delayed", making="0", taking="0", trade_ids=()))
        untracked.handle_user_event({"type": "order", "payload": {"id": "o2", "status": "MATCHED"}})
        assert untracked.orders["o2"]["delay_resolved"]
        await _drain(trading)
        await _drain(untracked)

    def test_fills_seen_on_the_user_stream_carry_their_receipt_time(self):
        trading, _, _, fills = _tracked_client()
        trading.handle_user_event({"type": "trade", "payload": trade("t1", "o1", status="MATCHED")})
        assert not fills  # not booked before on-chain confirmation
        trading.handle_user_event({"type": "trade", "payload": trade("t1", "o1", status="CONFIRMED")})
        received = fills[-1]["_latency_received"]
        assert isinstance(received["monotonic_ns"], int) and received["wall_time"] > 0
        # The receipt is when the match arrived, not the later confirmation.
        assert received == trading.trades["t1"]["received"]

    def test_fills_found_by_polling_get_no_invented_receipt_time(self):
        trading, _, _, fills = _tracked_client()
        trading.record_trade(trade("t1", "o1", status="CONFIRMED"))
        assert fills and "_latency_received" not in fills[-1]

    def test_the_report_times_sports_delays_and_splits_venues(self):
        signals = [_context("pm", PM), _context("pm-poll", PM), _context("k", "KXTEST")]
        events = [
            _row("pm", "order_delayed", 1_000_000_000),
            _row("pm", "delay_resolved", 2_200_000_000, observed_by="user_stream"),
            _row("pm-poll", "order_delayed", 1_000_000_000),
            _row("pm-poll", "delay_resolved", 3_000_000_000, observed_by="poll"),
            _row("k", "http_attempt_started", 1_000_000_000, attempt=1),
        ]
        report = build_latency_report(signals, events)
        assert report["latency_ms"]["sports_delay"] == {"samples": 1, "p50": 1200.0, "p95": 1200.0, "p99": 1200.0}
        assert "sports_delay" in report["clock_basis"]
        assert set(report["venues"]) == {"kalshi", "polymarket"}
        assert report["venues"]["polymarket"]["signal_count"] == 2
        assert report["venues"]["polymarket"]["latency_ms"]["sports_delay"]["samples"] == 1
        assert report["venues"]["kalshi"]["signal_count"] == 1
        assert report["venues"]["kalshi"]["latency_ms"]["sports_delay"]["samples"] == 0
        assert "venues" not in build_latency_report(signals, events, by_venue=False)
