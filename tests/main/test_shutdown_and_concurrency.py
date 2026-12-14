"""Exit-only shutdown and concurrent submission."""
import asyncio
from collections import defaultdict
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.strategy.executor import TradeExecutor
from src.strategy.opportunity_scorer import Opportunity, OpportunityScorer
from tests.factories import make_bot, make_executor
from tests.kalshi.async_client_helpers import client
from tests.strategy.executor.state_and_shutdown_helpers import _bare_executor
from tests.main.orchestration_helpers import _bot
from tests.strategy.executor.reconciliation_helpers import _executor, _fill, _terminal


def _worker_state(e):
    e.running = True
    e.submissions_enabled = True
    e.use_batch = False
    e.order_queue = asyncio.Queue()
    e.order_worker_task = e.cleanup_task = e.batch_task = None
    e.max_concurrent_orders = 10


class TestEmergencyShutdown:
    """Shutdown is exit-only; unsent entries never become unmonitored exposure."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('method', ['stop', 'emergency_stop'])
    async def test_stop_discards_queued_buys_without_worker(self, method):
        e, monitor, metadata = await _executor()
        _worker_state(e)
        metadata['order_id'] = None
        e.order_metadata_by_order_id.clear()
        e.kalshi_client.create_order = AsyncMock()
        await e.order_queue.put({**metadata, 'size': 10})

        report = await getattr(e, method)()

        assert report['safe_to_disconnect']
        e.kalshi_client.create_order.assert_not_awaited()
        assert not e.trade_metadata
        assert not e.pending_client_order_ids
        assert not await e.position_manager.get_pending_orders()
        await asyncio.wait_for(e.order_queue.join(), .1)

    @pytest.mark.asyncio
    async def test_worker_cannot_process_queued_entry_after_barrier(self):
        e = _bare_executor()
        e._process_order = AsyncMock()
        await e.order_queue.put({'client_order_id': 'new', 'action': 'buy'})
        e.block_new_entries()
        e.order_worker_task = asyncio.create_task(e._order_worker_loop())
        await e.stop()
        e._process_order.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_admission_barrier_also_rechecks_after_risk_reservation(self):
        e, monitor, metadata = await _executor()
        _worker_state(e)
        reserve = e.position_manager.reserve_pending_order

        async def raced_reservation(**kwargs):
            approved = await reserve(**kwargs)
            e.block_new_entries()
            return approved

        e.position_manager.reserve_pending_order = raced_reservation
        result = await e.execute_trade(
            'OTHER', 'yes', 'buy', 50, 10, .2,
            client_order_id='raced', sizing_edge=.2,
        )
        assert result is None
        assert e.order_queue.empty()
        assert 'raced' not in e.pending_client_order_ids
        assert {order['client_order_id'] for order in await e.position_manager.get_pending_orders()} == {'client-1'}

    @pytest.mark.asyncio
    async def test_stop_preserves_inflight_submission_and_delayed_fill(self):
        e, monitor, metadata = await _executor()
        _worker_state(e)
        metadata['order_id'] = None
        e.order_metadata_by_order_id.clear()
        entered, release = asyncio.Event(), asyncio.Event()

        async def create_order(**kwargs):
            entered.set()
            await release.wait()
            return {'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '5.00'}

        e.kalshi_client.create_order = AsyncMock(side_effect=create_order)
        e.order_worker_task = asyncio.create_task(e._order_worker_loop())
        await e.order_queue.put({**metadata, 'size': 10})
        await entered.wait()
        try:
            report = await e.emergency_stop(timeout=.01)
            assert not report['safe_to_disconnect']
            assert report['busy']
            assert not e.order_worker_task.done()
            assert metadata['submission_started']
            assert e.position_manager._total_exposure_unlocked() == 5
            assert await e.execute_trade(
                'OTHER', 'yes', 'buy', 50, 10, .2, sizing_edge=.2,
            ) is None

            release.set()
            await e.order_queue.join()
            report = await e.emergency_stop()
            assert not report['safe_to_disconnect']
            assert 'client-1' in e.pending_client_order_ids
            await e.handle_fill_update(_fill(metadata))
            report = await e.emergency_stop()
            assert not report['safe_to_disconnect']
            assert report['positions'][0]['size'] == 5
            assert 'TEST:yes' in monitor.position_targets
            assert e.running
        finally:
            release.set()
            e.order_worker_task.cancel()
            await e.order_worker_task

    @pytest.mark.asyncio
    async def test_stop_reconciles_accepted_order_before_reporting_safe(self):
        e, monitor, metadata = await _executor()
        _worker_state(e)
        e.kalshi_client.cancel_order = AsyncMock(return_value={
            'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '0.00',
        })
        report = await e.stop()
        e.kalshi_client.cancel_order.assert_awaited_once_with('exchange-1')
        assert report['safe_to_disconnect']
        assert not e.trade_metadata

    @pytest.mark.asyncio
    async def test_unknown_http_result_is_retained_not_assumed_unsubmitted(self):
        e, monitor, metadata = await _executor()
        _worker_state(e)
        metadata['order_id'] = None
        e.order_metadata_by_order_id.clear()
        e.kalshi_client.create_order = AsyncMock(side_effect=OSError('response lost'))
        e.kalshi_client.get_orders = AsyncMock(return_value={'orders': []})
        await e._process_order({**metadata, 'size': 10})
        report = await e.stop()
        assert not report['safe_to_disconnect']
        assert metadata['submission_uncertain']
        assert 'client-1' in e.pending_client_order_ids
        assert e.position_manager._total_exposure_unlocked() == 5

    @pytest.mark.asyncio
    async def test_exit_orders_remain_admissible_while_shutdown_has_open_position(self):
        e, monitor, metadata = await _executor('sell')
        _worker_state(e)
        await _terminal(e, fill_count_fp='0.00')
        report = await e.stop()
        assert not report['safe_to_disconnect']
        result = await e.execute_trade('TEST', 'yes', 'sell', 40, 5, 0, client_order_id='exit-2')
        assert result == 'exit-2'
        # Exits go to their own queue, so shutdown's entry barrier never holds them up.
        assert e.order_queue.empty()
        assert e.exit_queue.get_nowait()['action'] == 'sell'
        e.exit_queue.task_done()

    @pytest.mark.asyncio
    async def test_client_batch_entries_discarded_without_final_flush(self):
        e, monitor, metadata = await _executor()
        _worker_state(e)
        e.use_batch = True
        metadata['order_id'] = None
        e.order_metadata_by_order_id.clear()
        e.kalshi_client.discard_queued_entries = AsyncMock(return_value=[metadata])
        e.kalshi_client.flush_order_queue = AsyncMock()
        report = await e.stop()
        assert report['safe_to_disconnect']
        e.kalshi_client.flush_order_queue.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_kill_switch_blocks_entries_without_closing_exchange(self):
        bot = make_bot()
        bot.kill_switch_trip = None
        bot.running = True
        calls = []
        bot.executor = SimpleNamespace(block_new_entries=Mock(side_effect=lambda: calls.append('blocked')))
        bot.pinnodds_feed = SimpleNamespace(close=AsyncMock(side_effect=lambda: calls.append('feed_closed')))
        bot.kalshi_client = SimpleNamespace(close=AsyncMock())
        await bot._request_kill_switch_shutdown(SimpleNamespace(reason='loss', details='limit'))
        assert calls == ['blocked', 'feed_closed']
        assert not bot.running
        bot.kalshi_client.close.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_main_keeps_monitor_and_stream_until_risk_resolved(self, monkeypatch):
        bot = make_bot()
        unsafe = dict(safe_to_disconnect=False, positions=[], pending_order_ids=['entry'], busy=False)
        safe = {**unsafe, 'safe_to_disconnect': True, 'pending_order_ids': []}
        bot.executor = SimpleNamespace(emergency_stop=AsyncMock(side_effect=[unsafe, safe]))
        bot.exit_monitor = SimpleNamespace(running=True, stop=AsyncMock())
        bot.kalshi_client = SimpleNamespace(close=AsyncMock())
        monkeypatch.setattr('main.asyncio.sleep', AsyncMock())
        await bot._resolve_shutdown_exposure()
        assert bot.executor.emergency_stop.await_count == 2
        bot.exit_monitor.stop.assert_not_awaited()
        bot.kalshi_client.close.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_signal_request_is_immediate_barrier_not_process_exit(self):
        bot = make_bot()
        bot.running = True
        bot.executor = SimpleNamespace(
            block_new_entries=Mock(),
            _log_background_task_result=TradeExecutor._log_background_task_result,
        )
        bot.pinnodds_feed = SimpleNamespace(close=AsyncMock())
        bot.kalshi_client = SimpleNamespace(close=AsyncMock())
        bot.request_shutdown()
        assert not bot.running
        bot.executor.block_new_entries.assert_called_once()
        await bot._signal_close_task
        bot.pinnodds_feed.close.assert_awaited_once()
        bot.kalshi_client.close.assert_not_awaited()
        bot.request_shutdown()
        bot.executor.block_new_entries.assert_called_once()

    @pytest.mark.asyncio
    async def test_full_bot_shutdown_handles_one_latency_sample_and_stops_safely(self):
        bot = make_bot()
        calls = []
        bot.running = True
        bot.opportunity_execution_task = bot.cache_cleanup_task = bot.kill_switch_task = None
        bot.kill_switch_trip = None
        bot._pipeline_latencies = [12.5]
        bot._unmapped_event_count = bot._staleness_rejection_count = bot._orderbook_staleness_rejection_count = 0
        bot.executor = SimpleNamespace(
            block_new_entries=Mock(side_effect=lambda: calls.append('entry_barrier')),
            emergency_stop=AsyncMock(side_effect=lambda: calls.append('risk_resolved') or {'safe_to_disconnect': True}),
        )
        bot.exit_monitor = SimpleNamespace(
            stop=AsyncMock(side_effect=lambda: calls.append('monitor_stopped')),
            get_statistics=lambda: {'exits_by_reason': {}},
        )
        bot.pinnodds_feed = SimpleNamespace(close=AsyncMock(), get_stats=lambda: defaultdict(int))
        bot.kalshi_client = SimpleNamespace(close=AsyncMock(side_effect=lambda: calls.append('exchange_closed')))
        bot.ledger = SimpleNamespace(close=AsyncMock())
        bot.position_manager = SimpleNamespace(get_statistics=AsyncMock(return_value={}))
        bot.mapping_pipeline = SimpleNamespace(_started=False, _initialized=False)
        bot.circuit_breaker = SimpleNamespace(get_stats=lambda: SimpleNamespace(
            total_calls=0, successful_calls=0, failed_calls=0, rejected_calls=0,
            times_opened=0, times_closed=0, current_state='closed', last_failure_time=None,
        ))
        await bot.shutdown()
        assert calls == ['entry_barrier', 'risk_resolved', 'monitor_stopped', 'exchange_closed']

    @pytest.mark.asyncio
    @pytest.mark.parametrize('filled', [0, 5])
    async def test_active_batch_finishes_tracking_first_send_but_never_sends_next_buy(self, client, filled):
        e, monitor, first = await _executor()
        _worker_state(e)
        e.use_batch = True
        e.batch_flush_interval = 0
        e.kalshi_client = client
        client.get_fills = AsyncMock(return_value={'fills': []})
        first['order_id'] = None
        e.order_metadata_by_order_id.clear()
        second = {**first, 'client_order_id': 'client-2', 'ticker': 'OTHER'}
        e._store_order_metadata('client-2', second)
        e.pending_client_order_ids['client-2'] = e.pending_client_order_ids['client-1']
        await e.position_manager.reserve_pending_order(
            client_order_id='client-2', ticker='OTHER', side='yes', action='buy',
            size=10, price=50, edge=.2,
        )
        for metadata in (first, second):
            await e._process_order({**metadata, 'size': 10})

        entered, release = asyncio.Event(), asyncio.Event()

        async def submit(**kwargs):
            entered.set()
            await release.wait()
            return SimpleNamespace(to_dict=lambda: {
                'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': str(filled),
            })

        client.client.create_order_v2 = AsyncMock(side_effect=submit)
        e.batch_task = asyncio.create_task(e._batch_flush_loop())
        await asyncio.wait_for(entered.wait(), 1)
        try:
            assert not client.order_queue  # Batch already copied out of the client queue.
            report = await e.emergency_stop(timeout=.01)
            assert report['busy'] and not report['safe_to_disconnect']
            assert not e.batch_task.done()
            release.set()
            await asyncio.wait_for(e.batch_task, 1)
            report = await e.emergency_stop()
            assert report['safe_to_disconnect'] is (filled == 0)
            assert 'client-2' not in e.trade_metadata
            assert 'client-2' not in e.pending_client_order_ids
            client.client.create_order_v2.assert_awaited_once()
            if filled:
                await e.handle_fill_update(_fill(first))
                assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5
                assert 'TEST:yes' in monitor.position_targets
        finally:
            release.set()
            if not e.batch_task.done():
                await asyncio.wait_for(e.batch_task, 1)


def ranked_bot(count):
    bot = _bot()
    pending = [SimpleNamespace(ticker=str(i), side='yes', action='buy',
                               total_score=1, execution={}) for i in range(count)]

    def pop(limit):
        result = pending[:limit]
        del pending[:limit]
        return result

    bot.opportunity_scorer = SimpleNamespace(
        pop_best_opportunities=Mock(side_effect=pop),
        get_best_opportunities=Mock(side_effect=lambda limit: pending[:limit]),
        should_execute=Mock(return_value=True),
        expire_opportunities=Mock(),
    )
    bot._revalidate_selective_opportunity = AsyncMock(return_value={
        'price': 30, 'size': 1, 'edge': .2, 'sizing_edge': .2,
        'pinnacle_price': .5, 'kalshi_price': .3,
    })
    bot.executor.entry_admission_capacity = Mock(return_value=2)
    bot._opportunity_flush_event = asyncio.Event()
    bot._opportunity_flush_event.set()
    return bot, pending


class TestSubmissionConcurrency:
    def test_ranked_queue_reports_replacements_evictions_and_shutdown(self):
        report_drop = Mock()
        scorer = OpportunityScorer(max_opportunities=1, on_drop=report_drop)
        first = Opportunity("T", "yes", "buy", 52, 10, .08, edge_score=.5)
        newer = Opportunity("T", "yes", "buy", 52, 10, .08, edge_score=.6)
        weaker = Opportunity("U", "yes", "buy", 52, 10, .08, edge_score=.2)
        for opportunity in (first, newer, weaker):
            scorer.add_opportunity(opportunity)
        scorer.discard_opportunities("engine_stopped")
        assert [call.args for call in report_drop.call_args_list] == [
            (first, "superseded"), (weaker, "ranking_queue_full"), (newer, "engine_stopped"),
        ]

    @pytest.mark.asyncio
    async def test_only_a_successful_final_buy_check_records_pass_evidence(self):
        executor = make_executor()
        executor.event_recorder = SimpleNamespace(capture_nowait=Mock())
        executor._entry_submission_reason = AsyncMock(return_value=None)
        executor.ledger.record_decision = AsyncMock()
        executor.trade_metadata["b1"] = {
            "operating_mode": "shadow",
            "execution_context": {"sport": "29", "evaluation_sport": "Soccer", "alert_id": "original-alert"},
        }
        request = {"client_order_id": "b1", "ticker": "T", "action": "buy"}

        assert await executor._validate_entry_submission(request, submitting=False) is None
        executor.event_recorder.capture_nowait.assert_not_called()
        assert await executor._validate_entry_submission(request) is None
        executor.event_recorder.capture_nowait.assert_called_once_with(
            "entry_final_check_passed", source="executor", event_id="entry-final-check:b1",
            payload={"client_order_id": "b1", "ticker": "T", "alert_id": "original-alert",
                     "sport": "Soccer", "operating_mode": "shadow"},
        )
        book_failure = {'reason': 'Insufficient depth at the limit: 12 < 50', 'depth': 12}
        executor.trade_metadata['b1']['execution_context']['orderbook_validation'] = book_failure
        executor._entry_submission_reason.return_value = "orderbook_validation_failed"
        assert await executor._validate_entry_submission(request) == "orderbook_validation_failed"
        decision = executor.ledger.record_decision.await_args
        assert decision.args[:3] == ("b1:entry-skipped", "rejected", "orderbook_validation_failed")
        assert decision.args[3]["alert_id"] == "original-alert"
        assert decision.args[3]['orderbook_validation'] == book_failure
        assert executor.event_recorder.capture_nowait.call_count == 1

    @pytest.mark.asyncio
    async def test_expired_paused_signal_keeps_its_sport_and_records_no_order(self):
        bot, _ = ranked_bot(0)
        bot.event_recorder = SimpleNamespace(capture_nowait=Mock(), capture=AsyncMock())
        bot.latency_tracker = SimpleNamespace(reject_signal=Mock())
        scorer = bot.opportunity_scorer = OpportunityScorer(on_drop=bot._capture_ranked_drop)
        scorer.clock = SimpleNamespace(time=lambda: 106.0)
        opportunity = Opportunity("T", "yes", "buy", 52, 10, .08, timestamp=100.0)
        signal = {"signal_id": "test-signal"}
        token = main._EVALUATION_SPORT.set("Soccer")
        try:
            bot._queue_selective_opportunity(
                opportunity, pinnacle_price=.65, kalshi_price=.52, risk_context={"latency_signal": signal},
            )
        finally:
            main._EVALUATION_SPORT.reset(token)
        bot.executor.trading_mode = Mock(return_value="paused")
        bot.executor.entry_admission_capacity.return_value = 0

        assert await bot._flush_selective_opportunities() is False
        assert await bot._flush_selective_opportunities() is False
        assert not scorer.opportunities
        bot.executor.execute_trade.assert_not_awaited()
        bot.latency_tracker.reject_signal.assert_called_once_with(signal, "flush_expired_while_paused")
        bot.event_recorder.capture_nowait.assert_called_once()
        payload = bot.event_recorder.capture_nowait.call_args.kwargs["payload"]
        assert (payload["sport"], payload["reason"]) == ("Soccer", "flush_expired_while_paused")

    @pytest.mark.asyncio
    async def test_two_slots_skip_busy_market_preserve_fifo_and_leave_exit_capacity(self):
        executor = make_executor()
        executor.running = True
        release = asyncio.Event()
        both = asyncio.Event()
        exit_seen = asyncio.Event()
        seen = []
        active = set()
        maximum = 0

        async def process(order):
            nonlocal maximum
            market, identity = order['ticker'], order['client_order_id']
            if order['action'] == 'sell':
                exit_seen.set()
                return
            assert market not in active
            active.add(market)
            maximum = max(maximum, len(active))
            seen.append(identity)
            if len(active) == 2:
                both.set()
            await release.wait()
            active.remove(market)

        executor._process_order = process
        for identity, market in [('a1', 'A'), ('a2', 'A'), ('a3', 'A'), ('b1', 'B'), ('c1', 'C')]:
            executor.order_queue.put_nowait({'client_order_id': identity, 'ticker': market, 'action': 'buy'})
        dispatcher = asyncio.create_task(executor._order_worker_loop())
        exits = asyncio.create_task(executor._order_worker_loop(executor.exit_queue))
        try:
            await asyncio.wait_for(both.wait(), 1)
            assert seen == ['a1', 'b1']
            assert executor.entry_admission_capacity() == 0
            executor.exit_queue.put_nowait({'client_order_id': 'exit', 'ticker': 'A', 'action': 'sell'})
            await asyncio.wait_for(exit_seen.wait(), 1)
            release.set()
            await asyncio.wait_for(executor.order_queue.join(), 1)
            assert maximum == 2
            assert [value for value in seen if value.startswith('a')] == ['a1', 'a2', 'a3']
            assert 'c1' in seen
        finally:
            release.set()
            await asyncio.gather(*executor._entry_submissions.values(), return_exceptions=True)
            dispatcher.cancel()
            exits.cancel()
            await asyncio.gather(dispatcher, exits, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_dispatcher_cancellation_preserves_inflight_tasks_and_queue_accounting(self):
        executor = make_executor()
        executor.running = True
        entered, release = asyncio.Event(), asyncio.Event()

        async def process(order):
            entered.set()
            await release.wait()

        executor._process_order = process
        executor.order_queue.put_nowait({'client_order_id': 'one', 'ticker': 'A', 'action': 'buy'})
        dispatcher = asyncio.create_task(executor._order_worker_loop())
        await asyncio.wait_for(entered.wait(), 1)
        dispatcher.cancel()
        await dispatcher
        assert len(executor._entry_submissions) == 1
        assert not next(iter(executor._entry_submissions.values())).cancelled()
        release.set()
        await asyncio.wait_for(executor.order_queue.join(), 1)
        assert executor.entry_admission_capacity() == 2

    @pytest.mark.asyncio
    async def test_serial_configuration_remains_available(self):
        executor = make_executor(entry_submission_concurrency=1)
        assert executor.entry_admission_capacity() == 1
        assert make_executor(use_batch=True).entry_submission_concurrency == 1
        with pytest.raises(ValueError):
            make_executor(entry_submission_concurrency=3)

    @pytest.mark.asyncio
    async def test_same_market_backlog_does_not_hide_free_independent_slot(self):
        executor = make_executor()
        executor._entry_submissions['A'] = asyncio.current_task()
        executor.order_queue.put_nowait({'ticker': 'A', 'client_order_id': 'a2'})
        assert executor.entry_admission_capacity() == 1
        executor.order_queue.put_nowait({'ticker': 'B', 'client_order_id': 'b1'})
        assert executor.entry_admission_capacity() == 0
        executor._entry_submissions.clear()

    @pytest.mark.asyncio
    async def test_ranked_backlog_drains_without_waiting_for_timer(self, monkeypatch):
        monkeypatch.setattr(main.Config, 'SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS', 60)
        monkeypatch.setattr(main.Config, 'SELECTIVE_EXECUTION_MAX_PER_FLUSH', 1)
        bot, pending = ranked_bot(12)  # Exceeds the eight-pass per-turn budget.
        done = asyncio.Event()

        async def execute(**kwargs):
            if not pending:
                done.set()
            return 'id'

        bot.executor.execute_trade = AsyncMock(side_effect=execute)
        task = asyncio.create_task(bot._selective_execution_loop())
        try:
            await asyncio.wait_for(done.wait(), 1)
            assert bot.executor.execute_trade.await_count == 12
            assert bot._revalidate_selective_opportunity.await_count == 12
        finally:
            task.cancel()
            await task

    @pytest.mark.asyncio
    async def test_full_capacity_keeps_ranked_candidates_and_waits_for_wakeup(self, monkeypatch):
        monkeypatch.setattr(main.Config, 'SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS', 60)
        bot, pending = ranked_bot(1)
        bot.executor.entry_admission_capacity.return_value = 0
        task = asyncio.create_task(bot._selective_execution_loop())
        try:
            await asyncio.sleep(.02)
            assert len(pending) == 1
            bot.opportunity_scorer.pop_best_opportunities.assert_not_called()
            bot.executor.entry_admission_capacity.return_value = 2
            bot._opportunity_flush_event.set()
            for _ in range(100):
                if bot.executor.execute_trade.await_count:
                    break
                await asyncio.sleep(.001)
            bot.executor.execute_trade.assert_awaited_once()
        finally:
            task.cancel()
            await task

    @pytest.mark.asyncio
    async def test_rejected_backlog_is_consumed_once_without_spinning(self, monkeypatch):
        monkeypatch.setattr(main.Config, 'SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS', 60)
        monkeypatch.setattr(main.Config, 'SELECTIVE_EXECUTION_MAX_PER_FLUSH', 1)
        bot, pending = ranked_bot(3)
        bot._revalidate_selective_opportunity.return_value = None
        task = asyncio.create_task(bot._selective_execution_loop())
        try:
            await asyncio.sleep(.02)
            assert not pending
            assert bot.opportunity_scorer.pop_best_opportunities.call_count == 3
            bot.executor.execute_trade.assert_not_awaited()
            await asyncio.sleep(.02)
            assert bot.opportunity_scorer.pop_best_opportunities.call_count == 3
        finally:
            task.cancel()
            await task
