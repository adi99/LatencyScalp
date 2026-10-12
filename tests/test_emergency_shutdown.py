"""Shutdown is exit-only; unsent entries never become unmonitored exposure."""

import asyncio
from collections import defaultdict
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from main import LatencyBot
from src.strategy.executor import TradeExecutor
from tests.test_executor_shutdown import _bare_executor
from tests.test_terminal_order_reconciliation import _executor, _fill, _terminal
from tests.test_client_shutdown_safety import client
from tests.factories import make_bot


def _worker_state(e):
    e.running = True
    e.submissions_enabled = True
    e.use_batch = False
    e.order_queue = asyncio.Queue()
    e.order_worker_task = e.cleanup_task = e.batch_task = None
    e.max_concurrent_orders = 10


@pytest.mark.asyncio
@pytest.mark.parametrize('method', ['stop', 'emergency_stop'])
async def test_stop_discards_queued_buys_without_worker(method):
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
async def test_worker_cannot_process_queued_entry_after_barrier():
    e = _bare_executor()
    e._process_order = AsyncMock()
    await e.order_queue.put({'client_order_id': 'new', 'action': 'buy'})
    e.block_new_entries()
    e.order_worker_task = asyncio.create_task(e._order_worker_loop())
    await e.stop()
    e._process_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_admission_barrier_also_rechecks_after_risk_reservation():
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
async def test_stop_preserves_inflight_submission_and_delayed_fill():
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
async def test_stop_reconciles_accepted_order_before_reporting_safe():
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
async def test_unknown_http_result_is_retained_not_assumed_unsubmitted():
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
async def test_exit_orders_remain_admissible_while_shutdown_has_open_position():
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
async def test_client_batch_entries_discarded_without_final_flush():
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
async def test_kill_switch_blocks_entries_without_closing_exchange():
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
async def test_main_keeps_monitor_and_stream_until_risk_resolved(monkeypatch):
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
async def test_signal_request_is_immediate_barrier_not_process_exit():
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
async def test_full_bot_shutdown_handles_one_latency_sample_and_stops_safely():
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
async def test_active_batch_finishes_tracking_first_send_but_never_sends_next_buy(client, filled):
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
