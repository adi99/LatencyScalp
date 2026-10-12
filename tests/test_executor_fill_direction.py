import importlib.machinery
import importlib.util
import copy
import sys
import types
from types import SimpleNamespace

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


async def _noop_close_trade(**kwargs):
    return None


class _PositionManager:
    def __init__(self):
        self.recorded = []
        self.added = []
        self.closed = []
        self.released = []
        self.position = {"ticker": "TEST-MARKET", "side": "yes", "client_order_id": "entry-1"}

    async def record_trade(self, **kwargs):
        self.recorded.append(kwargs)

    async def add_position(self, **kwargs):
        self.added.append(kwargs)
        self.position = {
            "ticker": kwargs["ticker"],
            "side": kwargs["side"],
            "entry_price": kwargs["price"],
            "client_order_id": kwargs.get("client_order_id"),
        }

    async def close_position(self, **kwargs):
        self.closed.append(kwargs)
        self.position = None
        return 1.23

    async def release_pending_order(self, client_order_id, filled_size=None):
        self.released.append((client_order_id, filled_size))

    async def get_position(self, ticker, side=None, include_cost_basis=False):
        return self.position

    async def export_durable_state(self):
        return {
            "positions": [], "reservations": [],
            "daily": {"utc_day": "2026-09-23", "daily_pnl": "0", "daily_trades": 0},
            "trades": [],
            "test_state": copy.deepcopy({
                "recorded": self.recorded, "added": self.added,
                "closed": self.closed, "released": self.released,
                "position": self.position,
            }),
        }

    async def checkpoint_fill_effects(self, *, position_keys, client_order_ids):
        return (await self.export_durable_state())["test_state"]

    async def rollback_fill_effects(self, restored):
        self.recorded = restored["recorded"]
        self.added = restored["added"]
        self.closed = restored["closed"]
        self.released = restored["released"]
        self.position = restored["position"]


class _MetricsTracker:
    def __init__(self):
        self.open_trades = {}
        self.entries = []
        self.partial_exits = []

    async def record_trade_entry(self, **kwargs):
        self.entries.append(kwargs)

    async def record_partial_exit(self, **kwargs):
        self.partial_exits.append(kwargs)


def _executor(metadata):
    executor = make_executor()
    executor.ledger = LedgerStub()
    executor._fill_effect_states = {}
    executor.position_manager = _PositionManager()
    executor.metrics_tracker = _MetricsTracker()
    executor.trade_metadata = {metadata["client_order_id"]: metadata}
    order_id = metadata.get("order_id")
    executor.order_metadata_by_order_id = {order_id: metadata} if order_id else {}
    executor.unmatched_fills_by_order_id = {}
    executor.unmatched_fill_ids = set()
    executor.processed_fill_ids = set()
    executor.pending_lock = __import__("asyncio").Lock()
    executor.pending_client_order_ids = {}
    executor.fill_mismatch_count = 0
    executor.fill_mismatch_callbacks = []
    executor._fee_config_value = lambda name, default: default
    executor.close_trade = _noop_close_trade
    return executor


@pytest.mark.asyncio
async def test_canonical_fill_direction_opens_position_with_canonical_fields():
    executor = _executor({
        "client_order_id": "entry-1",
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "buy",
        "order_id": "order-1",
        "quantity": 5,
        "edge": 0.05,
        "pinnacle_price": 0.60,
        "kalshi_price": 0.50,
        "filled_size": 0,
        "fees_paid": 0.0,
        "exit_monitor": None,
    })

    await executor._apply_fill_update({
        "type": "fill",
        "msg": {
            "trade_id": "fill-1",
            "order_id": "order-1",
            "market_ticker": "TEST-MARKET",
            "outcome_side": "yes",
            "book_side": "bid",
            "count_fp": "5.00",
            "yes_price_dollars": "0.5000",
            "fee_cost": "0.00",
        },
    })

    assert executor.position_manager.recorded[0]["side"] == "yes"
    assert executor.position_manager.recorded[0]["action"] == "buy"
    assert executor.position_manager.added[0]["side"] == "yes"
    assert executor.position_manager.released == [("entry-1", 5)]


@pytest.mark.asyncio
async def test_no_fill_yes_book_price_is_converted_to_no_contract_price():
    executor = _executor({
        "client_order_id": "entry-no-1",
        "ticker": "TEST-MARKET",
        "side": "no",
        "action": "buy",
        "order_id": "order-no-1",
        "quantity": 5,
        "edge": 0.05,
        "pinnacle_price": 0.40,
        "kalshi_price": 0.40,
        "filled_size": 0,
        "fees_paid": 0.0,
        "exit_monitor": None,
    })

    await executor._apply_fill_update({
        "type": "fill",
        "msg": {
            "trade_id": "fill-no-1",
            "order_id": "order-no-1",
            "market_ticker": "TEST-MARKET",
            "outcome_side": "no",
            "book_side": "ask",
            "count_fp": "5.00",
            "yes_price_dollars": "0.6000",
            "fee_cost": "0.00",
        },
    })

    assert executor.position_manager.recorded[0]["side"] == "no"
    assert executor.position_manager.recorded[0]["price"] == 40
    assert executor.position_manager.added[0]["side"] == "no"
    assert executor.position_manager.added[0]["price"] == 40
    assert executor.metrics_tracker.entries[0]["entry_price"] == 40


@pytest.mark.asyncio
async def test_completed_entry_fill_clears_pending_tracking_but_keeps_trade_metadata():
    executor = _executor({
        "client_order_id": "entry-1",
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "buy",
        "order_id": "order-1",
        "quantity": 5,
        "edge": 0.05,
        "pinnacle_price": 0.60,
        "kalshi_price": 0.50,
        "filled_size": 0,
        "fees_paid": 0.0,
        "exit_monitor": None,
    })
    executor.pending_client_order_ids = {"entry-1": (123.0, 0)}

    await executor._apply_fill_update({
        "type": "fill",
        "msg": {
            "trade_id": "fill-1",
            "order_id": "order-1",
            "market_ticker": "TEST-MARKET",
            "outcome_side": "yes",
            "book_side": "bid",
            "count_fp": "5.00",
            "yes_price_dollars": "0.5000",
            "fee_cost": "0.00",
        },
    })

    assert "entry-1" not in executor.pending_client_order_ids
    assert "order-1" not in executor.order_metadata_by_order_id
    assert "entry-1" in executor.trade_metadata
    assert executor.trade_metadata["entry-1"]["status"] == "filled"
    assert executor.position_manager.released == [("entry-1", 5)]


@pytest.mark.asyncio
async def test_canonical_fill_direction_closes_position_with_canonical_fields():
    executor = _executor({
        "client_order_id": "exit-1",
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "sell",
        "order_id": "order-2",
        "quantity": 5,
        "edge": 0.0,
        "pinnacle_price": 0.0,
        "kalshi_price": 0.55,
        "filled_size": 0,
        "fees_paid": 0.0,
        "exit_monitor": SimpleNamespace(mark_position_closed=lambda **kwargs: None),
        "close_reason": "timeout",
    })

    await executor._apply_fill_update({
        "type": "fill",
        "msg": {
            "trade_id": "fill-2",
            "order_id": "order-2",
            "market_ticker": "TEST-MARKET",
            "outcome_side": "no",
            "book_side": "ask",
            "count_fp": "5.00",
            "yes_price_dollars": "0.5500",
            "fee_cost": "0.00",
        },
    })

    assert executor.position_manager.recorded[0]["side"] == "yes"
    assert executor.position_manager.recorded[0]["action"] == "sell"
    assert executor.position_manager.closed[0]["ticker"] == "TEST-MARKET"
    assert executor.position_manager.closed[0]["size"] == 5
    assert executor.position_manager.released == [("exit-1", 5)]


@pytest.mark.asyncio
async def test_missing_canonical_fill_direction_is_rejected():
    executor = _executor({
        "client_order_id": "entry-1",
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "buy",
        "order_id": "order-1",
        "quantity": 5,
        "edge": 0.05,
        "pinnacle_price": 0.60,
        "kalshi_price": 0.50,
        "filled_size": 0,
        "fees_paid": 0.0,
        "exit_monitor": None,
    })

    await executor._apply_fill_update({
        "type": "fill",
        "msg": {
            "trade_id": "fill-missing-canonical",
            "order_id": "order-1",
            "market_ticker": "TEST-MARKET",
            "side": "yes",
            "action": "buy",
            "count_fp": "5.00",
            "yes_price_dollars": "0.5000",
            "fee_cost": "0.00",
        },
    })

    assert executor.position_manager.recorded == []
    assert executor.position_manager.added == []
    assert executor.position_manager.released == []


@pytest.mark.asyncio
async def test_mismatched_canonical_direction_is_rejected():
    executor = _executor({
        "client_order_id": "exit-1",
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "sell",
        "order_id": "order-2",
        "quantity": 5,
        "edge": 0.0,
        "pinnacle_price": 0.0,
        "kalshi_price": 0.55,
        "filled_size": 0,
        "fees_paid": 0.0,
        "exit_monitor": None,
    })

    await executor._apply_fill_update({
        "type": "fill",
        "msg": {
            "trade_id": "fill-mismatch",
            "order_id": "order-2",
            "market_ticker": "TEST-MARKET",
            "outcome_side": "yes",
            "book_side": "bid",
            "count_fp": "5.00",
            "yes_price_dollars": "0.5500",
            "fee_cost": "0.00",
        },
    })

    assert executor.position_manager.recorded == []
    assert executor.position_manager.closed == []
    assert executor.position_manager.released == []
    assert executor.fill_mismatch_count == 1


@pytest.mark.asyncio
async def test_mismatched_canonical_direction_notifies_callbacks():
    executor = _executor({
        "client_order_id": "entry-1",
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "buy",
        "order_id": "order-1",
        "quantity": 5,
        "edge": 0.0,
        "pinnacle_price": 0.0,
        "kalshi_price": 0.55,
        "filled_size": 0,
        "fees_paid": 0.0,
        "exit_monitor": None,
    })
    mismatches = []
    executor.on_fill_mismatch(mismatches.append)

    await executor._apply_fill_update({
        "type": "fill",
        "msg": {
            "trade_id": "fill-mismatch-callback",
            "order_id": "order-1",
            "market_ticker": "TEST-MARKET",
            "outcome_side": "no",
            "book_side": "ask",
            "count_fp": "5.00",
            "yes_price_dollars": "0.5500",
            "fee_cost": "0.00",
        },
    })

    assert len(mismatches) == 1
    assert mismatches[0]["count"] == 1
