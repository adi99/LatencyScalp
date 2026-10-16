import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from tests.factories import make_executor
from tests.test_main_orchestration import _bot
import main


@pytest.mark.asyncio
async def test_two_slots_skip_busy_market_preserve_fifo_and_leave_exit_capacity():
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
async def test_dispatcher_cancellation_preserves_inflight_tasks_and_queue_accounting():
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
async def test_serial_configuration_remains_available():
    executor = make_executor(entry_submission_concurrency=1)
    assert executor.entry_admission_capacity() == 1
    assert make_executor(use_batch=True).entry_submission_concurrency == 1
    with pytest.raises(ValueError):
        make_executor(entry_submission_concurrency=3)


@pytest.mark.asyncio
async def test_same_market_backlog_does_not_hide_free_independent_slot():
    executor = make_executor()
    executor._entry_submissions['A'] = asyncio.current_task()
    executor.order_queue.put_nowait({'ticker': 'A', 'client_order_id': 'a2'})
    assert executor.entry_admission_capacity() == 1
    executor.order_queue.put_nowait({'ticker': 'B', 'client_order_id': 'b1'})
    assert executor.entry_admission_capacity() == 0
    executor._entry_submissions.clear()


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
    )
    bot._revalidate_selective_opportunity = AsyncMock(return_value={
        'price': 30, 'size': 1, 'edge': .2, 'sizing_edge': .2,
        'pinnacle_price': .5, 'kalshi_price': .3,
    })
    bot.executor.entry_admission_capacity = Mock(return_value=2)
    bot._opportunity_flush_event = asyncio.Event()
    bot._opportunity_flush_event.set()
    return bot, pending


@pytest.mark.asyncio
async def test_ranked_backlog_drains_without_waiting_for_timer(monkeypatch):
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
async def test_full_capacity_keeps_ranked_candidates_and_waits_for_wakeup(monkeypatch):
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
async def test_rejected_backlog_is_consumed_once_without_spinning(monkeypatch):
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
