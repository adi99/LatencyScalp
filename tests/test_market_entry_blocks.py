"""Kalshi market lifecycle events block entries on that market only."""

from unittest.mock import AsyncMock

import pytest

from tests.storage.ledger_helpers import (
    _assert_released,
    _buy,
    _decisions,
    _executor_unsent_order_cleanup as _executor,
)


@pytest.mark.asyncio
async def test_blocked_market_rejects_buys_but_other_markets_trade():
    executor = await _executor()
    executor.block_market("SETTLED-GAME", "market_settled")
    executor.block_market("SETTLED-GAME", "market_settled")

    assert await _buy(executor, "blocked", ticker="SETTLED-GAME") is None
    _assert_released(executor, "blocked")
    decision = (await _decisions(executor))["blocked:market-blocked"]
    assert decision["reason"] == "market_settled"

    assert await _buy(executor, "open", ticker="OPEN-GAME") is not None
    assert executor.trading_mode() == "active"
    assert executor.market_block_reason(None) is None
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_entry_queued_before_the_block_is_never_submitted():
    executor = await _executor()
    executor.submissions_enabled = True
    executor.kalshi_client.create_order = AsyncMock()
    await _buy(executor)
    request = executor.order_queue.get_nowait()

    executor.block_market("TEST-MARKET", "market_closed")
    assert await executor._validate_entry_submission(request) == "market_blocked"
    await executor._process_order(request)

    executor.kalshi_client.create_order.assert_not_awaited()
    _assert_released(executor)
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_block_arriving_during_validation_stops_submission():
    executor = await _executor()
    await _buy(executor)
    request = executor.order_queue.get_nowait()

    async def block_during_validation(metadata):
        executor.block_market("TEST-MARKET", "market_deactivated")

    executor.entry_validator = block_during_validation
    assert await executor._validate_entry_submission(request) == "market_blocked"
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_block_during_risk_lock_releases_the_reservation(monkeypatch):
    executor = await _executor()
    reserve = executor.position_manager.reserve_pending_order

    async def reserve_then_block(*args, **kwargs):
        result = await reserve(*args, **kwargs)
        executor.block_market("TEST-MARKET", "market_early_close")
        return result

    monkeypatch.setattr(executor.position_manager, "reserve_pending_order", reserve_then_block)
    assert await _buy(executor) is None
    _assert_released(executor)
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_unblocking_restores_entries_and_status_reports_blocks():
    executor = await _executor()
    executor.block_market("T", "market_deactivated")
    assert (await executor.risk_snapshot())["blocked_markets"] == 1
    executor.unblock_market("T")
    executor.unblock_market("T")
    assert executor.market_block_reason("T") is None
    assert await _buy(executor, ticker="T") is not None
    await executor.ledger.close()
