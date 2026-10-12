"""Orphaned pending exits are released; tracked ones keep blocking a second sell."""

import asyncio
import time
from unittest.mock import AsyncMock
import pytest
from tests.test_emergency_exits import setup


def _monitor_with_pending(age_seconds, *, tracked):
    monitor, position, book, _ = setup("yes", "stop_loss", size=8, depth=100)
    monitor.executor.pending_client_order_ids = {"exit-old": (time.time(), 0)} if tracked else {}
    monitor.executor.trade_metadata = {}
    monitor.pending_exit_orders["TEST:yes"] = ("exit-old", time.time() - age_seconds)
    return monitor, position


def test_stale_untracked_pending_exit_is_released():
    monitor, _ = _monitor_with_pending(60, tracked=False)
    assert monitor._release_orphaned_pending_exit("TEST:yes", monitor.pending_exit_orders["TEST:yes"])
    assert "TEST:yes" not in monitor.pending_exit_orders


@pytest.mark.parametrize("age,tracked", [(60, True), (1, False)])
def test_tracked_or_recent_pending_exit_is_kept(age, tracked):
    monitor, _ = _monitor_with_pending(age, tracked=tracked)
    pending = monitor.pending_exit_orders["TEST:yes"]
    assert not monitor._release_orphaned_pending_exit("TEST:yes", pending)
    assert monitor.pending_exit_orders["TEST:yes"] == pending


def test_pending_exit_is_kept_when_tracking_cannot_be_inspected():
    monitor, _ = _monitor_with_pending(60, tracked=False)
    del monitor.executor.pending_client_order_ids, monitor.executor.trade_metadata
    assert not monitor._release_orphaned_pending_exit("TEST:yes", monitor.pending_exit_orders["TEST:yes"])


def test_order_reserved_in_position_manager_is_still_tracked():
    monitor, _ = _monitor_with_pending(60, tracked=False)
    monitor.position_manager.pending_orders = {"exit-old": {"action": "sell"}}
    assert not monitor._release_orphaned_pending_exit("TEST:yes", monitor.pending_exit_orders["TEST:yes"])


@pytest.mark.asyncio
async def test_stop_loss_resumes_after_orphaned_pending_exit():
    monitor, _ = _monitor_with_pending(60, tracked=False)
    submitted = asyncio.Event()
    monitor.executor.execute_trade = AsyncMock(side_effect=lambda **_: submitted.set() or "exit-new")
    await monitor.start()
    try:
        await asyncio.wait_for(submitted.wait(), 1)
    finally:
        await monitor.stop()
    assert monitor.executor.execute_trade.await_args.kwargs["close_reason"] == "stop_loss"
    assert monitor.pending_exit_orders["TEST:yes"][0] == "exit-new"


@pytest.mark.asyncio
async def test_tracked_pending_exit_still_prevents_a_second_sell():
    monitor, _ = _monitor_with_pending(60, tracked=True)
    monitor.config.EXIT_MONITOR_INTERVAL = 0.01
    await monitor.start()
    try:
        await asyncio.sleep(0.1)
    finally:
        await monitor.stop()
    monitor.executor.execute_trade.assert_not_awaited()
