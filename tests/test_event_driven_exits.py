"""Convergence reacts to book updates without minimum-hold or poll delays."""

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from tests.test_emergency_exits import setup


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes"])
async def test_early_convergence_requires_executable_profit(side):
    monitor, position, book, _ = setup(side, size=8, depth=100)
    monitor.fair_value_provider = AsyncMock(return_value=.67)
    position['entry_time'] = datetime.now(timezone.utc)
    book.bid, book.ask = 64, 66
    condition = await monitor._check_exit_conditions(position)
    assert condition.should_exit and condition.reason == 'convergence'
    assert condition.exit_price == 64
    monitor.config.MIN_NET_PROFIT_DOLLARS = 100
    assert not (await monitor._check_exit_conditions(position)).should_exit
    monitor.config.MIN_NET_PROFIT_DOLLARS = .01
    book.depth = 0
    assert not (await monitor._check_exit_conditions(position)).should_exit


@pytest.mark.asyncio
@pytest.mark.parametrize('message_type', ['orderbook_snapshot', 'orderbook_delta'])
@pytest.mark.parametrize('side', ['yes'])
async def test_book_update_wakes_worker_and_bursts_do_not_duplicate_exit(message_type, side):
    monitor, position, book, _ = setup(side, size=8, depth=100)
    monitor.fair_value_provider = AsyncMock(return_value=.65)
    monitor.config.EXIT_MONITOR_INTERVAL = 60
    position['entry_time'] = datetime.now(timezone.utc)
    book.bid, book.ask = 51, 53
    checked = asyncio.Event()
    submitted = asyncio.Event()
    release_submission = asyncio.Event()
    original_check = monitor._check_exit_conditions

    async def check(position):
        result = await original_check(position)
        checked.set()
        return result

    async def sell(**kwargs):
        submitted.set()
        await release_submission.wait()
        return 'exit-1'

    monitor._check_exit_conditions = check
    monitor.executor.execute_trade = AsyncMock(side_effect=sell)
    await monitor.start()
    try:
        await asyncio.wait_for(checked.wait(), 1)
        assert not monitor.executor.execute_trade.called
        book.bid, book.ask = 64, 66
        update = {'type': message_type, 'msg': {'market_ticker': 'TEST'}}
        monitor.on_orderbook_update(update)
        await asyncio.wait_for(submitted.wait(), 1)
        for _ in range(100):
            monitor.on_orderbook_update(update)
        checked.clear()
        next_pass = asyncio.Event()
        original_positions = monitor.position_manager.get_all_positions

        async def positions():
            next_pass.set()
            return await original_positions()

        monitor.position_manager.get_all_positions = positions
        release_submission.set()
        await asyncio.wait_for(next_pass.wait(), 1)
        assert monitor.executor.execute_trade.await_count == 1
        order = monitor.executor.execute_trade.await_args.kwargs
        assert (order['action'], order['side'], order['price']) == ('sell', side, 64)
        assert order['close_reason'] == 'convergence'
    finally:
        release_submission.set()
        await monitor.stop()
    assert monitor.monitor_task.done()
    monitor._orderbook_changed.clear()
    monitor.on_orderbook_update(update)
    assert not monitor._orderbook_changed.is_set()


@pytest.mark.asyncio
async def test_unrelated_market_does_not_wake_worker():
    monitor, _, _, _ = setup()
    monitor.running = True
    monitor.on_orderbook_update({'msg': {'market_ticker': 'OTHER'}})
    monitor.on_orderbook_update({'msg': {}})
    assert not monitor._orderbook_changed.is_set()


@pytest.mark.asyncio
async def test_periodic_fallback_checks_timeout_without_book_updates():
    monitor, _, _, _ = setup(reason='timeout', depth=100)
    monitor.config.EXIT_MONITOR_INTERVAL = .01
    submitted = asyncio.Event()

    async def sell(**kwargs):
        assert kwargs['close_reason'] == 'timeout'
        submitted.set()
        return 'exit-1'

    monitor.executor.execute_trade = AsyncMock(side_effect=sell)
    # First pass has no positions; the periodic fallback must discover them.
    position = monitor.position_manager.get_all_positions.return_value
    monitor.position_manager.get_all_positions.side_effect = [[], position]
    await monitor.start()
    try:
        await asyncio.wait_for(submitted.wait(), 1)
    finally:
        await monitor.stop()
