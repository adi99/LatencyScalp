"""Orders admitted but never submitted must not leak state in memory or the ledger."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.storage.ledger import TransactionalLedger
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager


async def _executor(*, ledger=None, max_queue_size=10):
    if ledger is None:
        ledger = TransactionalLedger("sqlite+aiosqlite:///:memory:")
        await ledger.initialize()
    client = SimpleNamespace(block_new_entries=Mock())
    executor = TradeExecutor(
        client, PositionManager(100, 1000, 300), ledger,
        submissions_enabled=False, simulate_fills=False,
        metrics_file=".ledger-test-data/unsent-order-metrics.json",
        max_queue_size=max_queue_size,
    )
    return executor


async def _buy(executor, client_order_id="new", ticker="TEST-MARKET", size=4):
    return await executor.execute_trade(
        ticker=ticker, side="yes", action="buy", price=40, size=size,
        edge=.1, sizing_edge=.1, pinnacle_price=.5, kalshi_price=.4,
        client_order_id=client_order_id,
    )


def _assert_released(executor, client_order_id="new"):
    assert client_order_id not in executor.position_manager.pending_orders
    assert client_order_id not in executor.pending_client_order_ids
    assert client_order_id not in executor.trade_metadata


async def _durable(executor):
    state = await executor.ledger.load_runtime_state()
    orders = {order["client_order_id"]: order for order in state["orders"]}
    reservations = {row["client_order_id"] for row in state["reservations"]}
    return orders, reservations


async def _decisions(executor):
    from sqlalchemy import select
    from src.storage.ledger import strategy_decisions
    async with executor.ledger.engine.connect() as connection:
        rows = (await connection.execute(select(strategy_decisions))).mappings().all()
    return {row["decision_id"]: row for row in rows}


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", ["cleaned", "expired", "reservation", "edge", "validator_error"])
async def test_invalid_queued_entry_never_reaches_client(invalid):
    executor = await _executor()
    executor.submissions_enabled = True
    executor.kalshi_client.create_order = AsyncMock()
    await _buy(executor)
    request = executor.order_queue.get_nowait()
    if invalid == "cleaned":
        await executor._drop_order_state("new")
    elif invalid == "expired":
        executor.entry_max_age_seconds = -1
    elif invalid == "reservation":
        await executor.position_manager.release_pending_order("new")
    elif invalid == "edge":
        executor.entry_validator = AsyncMock(return_value="entry_edge_expired")
    else:
        executor.entry_validator = AsyncMock(side_effect=RuntimeError("validation unavailable"))
    await executor._process_order(request)
    executor.kalshi_client.create_order.assert_not_awaited()
    _assert_released(executor)
    assert "new" not in (await _durable(executor))[1]
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_cleanup_during_validation_invalidates_submission():
    executor = await _executor()
    await _buy(executor)
    request = executor.order_queue.get_nowait()

    async def cleanup(metadata):
        await executor._drop_order_state("new")

    executor.entry_validator = cleanup
    assert await executor._validate_entry_submission(request) == "entry_intent_missing"
    _assert_released(executor)
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_fresh_reserved_intent_passes_but_changed_price_does_not():
    executor = await _executor()
    await _buy(executor)
    request = executor.order_queue.get_nowait()
    assert await executor._validate_entry_submission({**request, "price": 41}) == "entry_intent_mismatch"
    assert await executor._validate_entry_submission(request) is None
    assert executor.trade_metadata["new"]["submission_started"] is True
    assert await executor._validate_entry_submission({"action": "sell"}) is None
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_full_queue_rejects_before_anything_is_persisted():
    executor = await _executor(max_queue_size=1)
    assert await _buy(executor, "first") == "first"

    assert await _buy(executor, "new", ticker="OTHER-MARKET") is None

    _assert_released(executor)
    orders, reservations = await _durable(executor)
    assert "new" not in orders
    assert reservations == {"first"}
    decision = (await _decisions(executor))["new:queue-rejected"]
    assert decision["reason"] == "order_queue_full"
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_queue_filled_while_saving_marks_saved_order_discarded():
    executor = await _executor(max_queue_size=1)
    real_sync = executor.ledger.sync_runtime_state
    saving = asyncio.Event()
    proceed = asyncio.Event()

    async def slow_sync(runtime_state, order_rows=()):
        if any(row.get("client_order_id") == "new" for row in order_rows) and not saving.is_set():
            saving.set()
            await proceed.wait()
        await real_sync(runtime_state, order_rows)

    executor.ledger.sync_runtime_state = slow_sync
    task = asyncio.create_task(_buy(executor, "new"))
    await saving.wait()
    executor.order_queue.put_nowait({"client_order_id": "someone-else"})
    proceed.set()

    assert await task is None
    _assert_released(executor)
    orders, reservations = await _durable(executor)
    assert orders["new"]["discarded"] is True
    assert "new" not in reservations
    assert "new:queue-rejected" in await _decisions(executor)
    await executor.ledger.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [ConnectionError("db down"), OSError("disk"), RuntimeError("fence")])
async def test_persistence_failure_releases_reservation_for_any_error(error):
    executor = await _executor()
    executor.ledger.sync_runtime_state = AsyncMock(side_effect=error)

    assert await _buy(executor) is None

    _assert_released(executor)
    assert executor.order_queue.empty()
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_decision_failure_after_save_discards_saved_order():
    executor = await _executor()
    real_record = executor.ledger.record_decision

    async def fail_accept(decision_id, *args):
        if decision_id.endswith(":accepted"):
            raise ConnectionError("db down")
        return await real_record(decision_id, *args)

    executor.ledger.record_decision = fail_accept

    assert await _buy(executor) is None

    _assert_released(executor)
    orders, reservations = await _durable(executor)
    assert orders["new"]["discarded"] is True
    assert "new" not in reservations
    assert (await _decisions(executor))["new:metadata-rejected"]["reason"] == "order_tracking_failed"
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_cleanup_failure_still_releases_memory_and_does_not_raise():
    executor = await _executor(max_queue_size=1)
    assert await _buy(executor, "first") == "first"
    executor.ledger.sync_runtime_state = AsyncMock(side_effect=ConnectionError("db down"))
    executor.ledger.record_decision = AsyncMock(side_effect=ConnectionError("db down"))

    assert await _buy(executor, "new", ticker="OTHER-MARKET") is None

    _assert_released(executor)
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_restart_does_not_restore_discarded_orders():
    ledger = TransactionalLedger("sqlite+aiosqlite:///:memory:")
    await ledger.initialize()
    executor = await _executor(ledger=ledger)
    assert await _buy(executor, "kept") == "kept"
    real_record = ledger.record_decision

    async def fail_accept(decision_id, *args):
        if decision_id == "dropped:accepted":
            raise ConnectionError("db down")
        return await real_record(decision_id, *args)

    ledger.record_decision = fail_accept
    assert await _buy(executor, "dropped", ticker="OTHER-MARKET") is None
    ledger.record_decision = real_record
    orders, _reservations = await _durable(executor)
    assert set(orders) == {"kept", "dropped"}

    restarted = await _executor(ledger=ledger)
    await restarted.start()
    try:
        assert "dropped" not in restarted.trade_metadata
        assert "kept" in restarted.trade_metadata
    finally:
        await restarted.stop()
        await ledger.close()


@pytest.mark.asyncio
async def test_dropping_a_partially_filled_order_keeps_it_restorable():
    executor = await _executor()
    assert await _buy(executor) == "new"
    executor.trade_metadata["new"]["filled_size"] = 2

    await executor._drop_order_state("new")

    assert "discarded" not in executor.trade_metadata["new"]
    orders, _reservations = await _durable(executor)
    assert not orders["new"].get("discarded")
    await executor.ledger.close()
