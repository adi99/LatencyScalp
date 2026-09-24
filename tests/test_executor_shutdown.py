import asyncio
import importlib.machinery
import importlib.util
import sys
import types

import pytest

if importlib.util.find_spec("kalshi_python_async") is None:
    kalshi_sdk = types.ModuleType("kalshi_python_async")
    kalshi_sdk.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async", None)

    class _Configuration:
        pass

    class _KalshiClient:
        pass

    kalshi_sdk.Configuration = _Configuration
    kalshi_sdk.KalshiClient = _KalshiClient

    kalshi_models = types.ModuleType("kalshi_python_async.models")
    kalshi_models.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async.models", None)
    sys.modules["kalshi_python_async"] = kalshi_sdk
    sys.modules["kalshi_python_async.models"] = kalshi_models

from src.strategy.executor import TradeExecutor
from tests.ledger_stub import LedgerStub
from src.strategy.position_manager import PositionManager


def _bare_executor():
    executor = object.__new__(TradeExecutor)
    executor.ledger = LedgerStub()
    executor._fill_effect_states = {}
    executor.running = True
    executor.order_queue = asyncio.Queue()
    executor.pending_lock = asyncio.Lock()
    executor.pending_client_order_ids = {}
    executor.position_manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=1000,
    )
    executor.cleanup_task = None
    executor.batch_task = None
    executor.trade_metadata = {}
    executor.use_batch = False
    return executor


async def _sleeping_cleanup():
    try:
        await asyncio.sleep(60)
    except asyncio.CancelledError:
        raise


@pytest.mark.asyncio
async def test_shutdown_drains_queued_exit_before_stopping_worker():
    executor = _bare_executor()
    processed = []

    async def _process_order(order_request):
        processed.append(order_request["client_order_id"])

    executor._process_order = _process_order
    executor.order_worker_task = asyncio.create_task(executor._order_worker_loop())
    await executor.order_queue.put({"client_order_id": "order-1", "action": "sell"})

    await asyncio.wait_for(executor.emergency_stop(), timeout=1.0)

    assert processed == ["order-1"]
    assert executor.order_queue.empty()
    assert not executor.running


@pytest.mark.asyncio
async def test_shutdown_does_not_hang_after_worker_processing_error():
    executor = _bare_executor()
    processed = []

    async def _process_order(order_request):
        processed.append(order_request["client_order_id"])
        raise RuntimeError("order failed")

    executor._process_order = _process_order
    executor.order_worker_task = asyncio.create_task(executor._order_worker_loop())
    await executor.order_queue.put({"client_order_id": "order-1", "action": "sell"})

    await asyncio.wait_for(executor.emergency_stop(), timeout=1.0)

    assert processed == ["order-1"]
    assert executor.order_queue.empty()
    assert not executor.running


@pytest.mark.asyncio
async def test_position_statistics_does_not_reenter_exposure_lock():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=1000,
    )
    await manager.add_position(
        ticker="TEST-MARKET",
        side="yes",
        size=10,
        price=50,
        edge=0.05,
    )
    await manager.record_trade(
        ticker="TEST-MARKET",
        side="yes",
        action="buy",
        size=10,
        price=50,
        edge=0.05,
    )

    stats = await asyncio.wait_for(manager.get_statistics(), timeout=1.0)

    assert stats["total_exposure"] == 5


@pytest.mark.asyncio
async def test_stop_cancels_cleanup_task():
    executor = _bare_executor()
    executor.order_worker_task = None
    executor.cleanup_task = asyncio.create_task(_sleeping_cleanup())

    await executor.stop()

    assert executor.cleanup_task.cancelled()
    assert not executor.running
