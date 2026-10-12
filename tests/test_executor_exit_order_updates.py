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
from tests.factories import make_executor


class _PositionManager:
    def __init__(self):
        self.released = []

    async def release_pending_order(self, client_order_id, filled_size=None):
        self.released.append((client_order_id, filled_size))

    async def export_durable_state(self):
        return {
            "positions": [], "reservations": [],
            "daily": {"utc_day": "2026-09-23", "daily_pnl": "0", "daily_trades": 0},
            "trades": [],
        }


class _ExitMonitor:
    def __init__(self):
        self.pending_exit_orders = {"TEST-MARKET": "exit-1"}
        self.cleared = []

    def clear_pending_exit(self, ticker, client_order_id=None, side=None):
        self.cleared.append((ticker, client_order_id))
        existing = self.pending_exit_orders.get(ticker)
        if existing and (client_order_id is None or existing == client_order_id):
            self.pending_exit_orders.pop(ticker, None)


def _executor_with_exit_metadata(filled_size=0):
    executor = make_executor()
    executor.ledger = LedgerStub()
    executor._fill_effect_states = {}
    executor.pending_lock = asyncio.Lock()
    executor.pending_client_order_ids = {"exit-1": (0.0, 0)}
    executor.position_manager = _PositionManager()
    executor.unmatched_fills_by_order_id = {}
    executor.order_metadata_by_order_id = {}
    executor.exit_monitor = _ExitMonitor()
    executor.trade_metadata = {
        "exit-1": {
            "client_order_id": "exit-1",
            "order_id": None,
            "ticker": "TEST-MARKET",
            "side": "yes",
            "action": "sell",
            "price": 55,
            "quantity": 10,
            "filled_size": filled_size,
            "exit_monitor": executor.exit_monitor,
            "close_reason": "timeout",
        }
    }
    return executor


@pytest.mark.asyncio
async def test_canceled_exit_order_clears_pending_exit_monitor_block():
    executor = _executor_with_exit_metadata(filled_size=0)

    executor._handle_order_update({
        "type": "user_order",
        "msg": {
            "client_order_id": "exit-1",
            "order_id": "exchange-order-1",
            "ticker": "TEST-MARKET",
            "status": "canceled",
            "fill_count_fp": "0.00",
        },
    })
    await asyncio.sleep(0)

    assert executor.exit_monitor.cleared == [("TEST-MARKET", "exit-1")]
    assert executor.exit_monitor.pending_exit_orders == {}
    assert executor.position_manager.released == [("exit-1", None)]
    assert "exit-1" not in executor.trade_metadata


@pytest.mark.asyncio
async def test_partially_filled_expired_exit_resumes_only_after_reported_fills_are_applied():
    executor = _executor_with_exit_metadata(filled_size=4)

    executor._handle_order_update({
        "type": "user_order",
        "msg": {
            "client_order_id": "exit-1",
            "order_id": "exchange-order-1",
            "ticker": "TEST-MARKET",
            "status": "expired",
            "fill_count_fp": "4.00",
        },
    })
    await asyncio.sleep(0)

    assert executor.exit_monitor.cleared == [("TEST-MARKET", "exit-1")]
    assert executor.exit_monitor.pending_exit_orders == {}
    assert executor.position_manager.released == [("exit-1", None)]
    assert "exit-1" not in executor.trade_metadata
