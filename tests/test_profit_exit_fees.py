"""Convergence ignores the sunk entry fee; break-even still covers both fees."""

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock
import pytest
from tests.test_emergency_exits import setup


@pytest.mark.asyncio
async def test_convergence_ignores_sunk_entry_fee():
    monitor, position, book, _ = setup("yes", size=8, depth=100)
    monitor.fair_value_provider = AsyncMock(return_value=.65)
    position["entry_time"] = datetime.now(timezone.utc)
    book.bid, book.ask = 64, 66
    with_entry = monitor._calculate_net_profit(50, 64, 8, "yes", ticker="TEST")
    without_entry = monitor._calculate_net_profit(50, 64, 8, "yes", ticker="TEST", include_entry_fee=False)
    assert without_entry > with_entry
    # Profitable only once the sunk entry fee is excluded.
    monitor.config.MIN_NET_PROFIT_DOLLARS = (with_entry + without_entry) / 2
    condition = await monitor._check_exit_conditions(position)
    assert condition.should_exit and condition.reason == "convergence"


@pytest.mark.asyncio
async def test_break_even_still_requires_covering_both_fees():
    monitor, position, book, _ = setup("yes", size=8, depth=100)
    monitor.register_position("TEST", "yes", 50, 90, "entry-1")  # Far target: no convergence
    monitor.position_targets["TEST:yes"]["target_price"] = 90
    position["entry_time"] = datetime.now(timezone.utc)
    monitor.config.MIN_HOLD_TIME_SECONDS = 0
    monitor.config.BREAK_EVEN_MIN_HOLD_SECONDS = 0
    book.bid, book.ask = 51, 53
    with_entry = monitor._calculate_net_profit(50, 51, 8, "yes", ticker="TEST")
    without_entry = monitor._calculate_net_profit(50, 51, 8, "yes", ticker="TEST", include_entry_fee=False)
    monitor.config.MIN_NET_PROFIT_DOLLARS = (with_entry + without_entry) / 2
    condition = await monitor._check_exit_conditions(position)
    assert not (condition.should_exit and condition.reason == "break_even")
