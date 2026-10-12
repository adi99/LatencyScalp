"""Exits have their own queue and one failing exit check does not stop the others."""

import asyncio
from unittest.mock import AsyncMock
import pytest
from tests.test_emergency_exits import setup
from tests.test_unsent_order_cleanup import _executor


@pytest.mark.asyncio
async def test_exits_use_their_own_queue():
    executor = await _executor()
    await executor.position_manager.add_position("EXIT-MKT", "yes", 5, 40, 0.05)
    await executor.execute_trade(
        ticker="ENTRY-MKT", side="yes", action="buy", price=40, size=4,
        edge=.1, sizing_edge=.1, client_order_id="entry",
    )
    await executor.execute_trade(
        ticker="EXIT-MKT", side="yes", action="sell", price=38, size=5,
        edge=0.0, client_order_id="exit",
    )
    assert executor.order_queue.get_nowait()["client_order_id"] == "entry"
    assert executor.exit_queue.get_nowait()["client_order_id"] == "exit"
    assert executor.order_queue.empty() and executor.exit_queue.empty()


@pytest.mark.asyncio
async def test_exit_submits_while_entry_validation_is_still_running():
    executor = await _executor()
    executor.submissions_enabled = True
    entry_validating = asyncio.Event()
    release_entry = asyncio.Event()

    async def slow_validator(metadata):
        # Stands in for a REST verification that can take up to a second.
        entry_validating.set()
        await release_entry.wait()
        return None

    submitted = []

    async def create_order(**kwargs):
        submitted.append(kwargs["action"])
        return {"order": {"order_id": f"oid-{kwargs['client_order_id']}", "status": "resting"}}

    executor.entry_validator = slow_validator
    executor.kalshi_client.create_order = AsyncMock(side_effect=create_order)
    executor.ledger.record_order = AsyncMock()
    await executor.position_manager.add_position("EXIT-MKT", "yes", 5, 40, 0.05)

    executor.running = True
    workers = [
        asyncio.create_task(executor._order_worker_loop()),
        asyncio.create_task(executor._order_worker_loop(executor.exit_queue)),
    ]
    try:
        await executor.execute_trade(
            ticker="ENTRY-MKT", side="yes", action="buy", price=40, size=4,
            edge=.1, sizing_edge=.1, client_order_id="entry",
        )
        await asyncio.wait_for(entry_validating.wait(), 1)
        await executor.execute_trade(
            ticker="EXIT-MKT", side="yes", action="sell", price=38, size=5,
            edge=0.0, client_order_id="exit",
        )
        for _ in range(100):
            if submitted:
                break
            await asyncio.sleep(0.01)
        # The stop-loss reached the exchange while the entry was still blocked.
        assert submitted == ["sell"]
    finally:
        release_entry.set()
        executor.running = False
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)


@pytest.mark.asyncio
async def test_emergency_stop_drains_the_exit_queue():
    executor = await _executor()
    await executor.position_manager.add_position("EXIT-MKT", "yes", 5, 40, 0.05)
    await executor.execute_trade(
        ticker="EXIT-MKT", side="yes", action="sell", price=38, size=5,
        edge=0.0, client_order_id="exit",
    )
    assert not executor.exit_queue.empty()
    processed = []

    async def process(order_request):
        processed.append(order_request["client_order_id"])

    executor._process_order = process
    await executor.emergency_stop(timeout=1)
    assert processed == ["exit"]
    assert executor.exit_queue.empty()


@pytest.mark.asyncio
async def test_exit_check_failure_is_isolated_to_its_position():
    monitor, position, book, _ = setup("yes", "stop_loss", size=8, depth=100)
    broken = {**position, "ticker": "BROKEN"}
    monitor.register_position("BROKEN", "yes", 50, 65, "entry-broken")
    # The broken position is checked first, as a poisoned one would be.
    monitor.position_manager.get_all_positions = AsyncMock(return_value=[broken, position])
    original_check = monitor._check_exit_conditions

    async def check(pos):
        if pos["ticker"] == "BROKEN":
            raise KeyError("corrupt position state")
        return await original_check(pos)

    monitor._check_exit_conditions = check
    submitted = asyncio.Event()
    monitor.executor.execute_trade = AsyncMock(side_effect=lambda **_: submitted.set() or "exit-1")
    await monitor.start()
    try:
        await asyncio.wait_for(submitted.wait(), 1)
    finally:
        await monitor.stop()
    order = monitor.executor.execute_trade.await_args.kwargs
    assert (order["ticker"], order["close_reason"]) == ("TEST", "stop_loss")
