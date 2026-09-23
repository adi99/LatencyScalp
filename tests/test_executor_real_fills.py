import importlib.machinery
import importlib.util
import sys
import time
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
from src.strategy.position_manager import PositionManager


class _KalshiClient:
    def __init__(self):
        self.canceled = []

    async def create_order(self, **kwargs):
        return {"order": {"order_id": "exchange-order-1"}}

    async def cancel_order(self, order_id):
        self.canceled.append(order_id)
        return {"order_id": order_id, "status": "canceled", "fill_count_fp": "0.00"}


class _FlatKalshiClient(_KalshiClient):
    async def create_order(self, **kwargs):
        return {
            "order_id": "exchange-order-1",
            "client_order_id": kwargs["client_order_id"],
        }


class _CapturingKalshiClient(_FlatKalshiClient):
    def __init__(self):
        super().__init__()
        self.created_order_kwargs = None

    async def create_order(self, **kwargs):
        self.created_order_kwargs = kwargs
        return await super().create_order(**kwargs)


class _PositionManager:
    def __init__(self):
        self.added = []
        self.released = []

    async def add_position(self, **kwargs):
        self.added.append(kwargs)

    async def release_pending_order(self, client_order_id, filled_size=None):
        self.released.append((client_order_id, filled_size))


def _executor_with_order_metadata():
    executor = object.__new__(TradeExecutor)
    executor.kalshi_client = _KalshiClient()
    executor.position_manager = _PositionManager()
    executor.dry_run = False
    executor.use_batch = False
    executor.pending_lock = __import__("asyncio").Lock()
    executor.pending_client_order_ids = {"entry-1": (time.time(), 0)}
    executor.trade_metadata = {
        "entry-1": {
            "client_order_id": "entry-1",
            "order_id": None,
            "ticker": "TEST-MARKET",
            "side": "yes",
            "action": "buy",
            "price": 50,
            "quantity": 5,
            "edge": 0.05,
            "pinnacle_price": 0.60,
            "kalshi_price": 0.50,
            "filled_size": 0,
            "fees_paid": 0.0,
            "exit_monitor": None,
        }
    }
    executor.order_metadata_by_order_id = {}
    executor.unmatched_fills_by_order_id = {}
    executor.unmatched_fill_ids = set()
    executor.processed_fill_ids = set()
    return executor


@pytest.mark.asyncio
async def test_order_acceptance_does_not_create_position_or_clear_pending_tracking():
    executor = _executor_with_order_metadata()

    await executor._process_order({
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "buy",
        "price": 50,
        "size": 5,
        "edge": 0.05,
        "pinnacle_price": 0.60,
        "kalshi_price": 0.50,
        "client_order_id": "entry-1",
    })

    assert executor.position_manager.added == []
    assert "entry-1" in executor.pending_client_order_ids
    assert executor.trade_metadata["entry-1"]["order_id"] == "exchange-order-1"
    assert executor.trade_metadata["entry-1"]["filled_size"] == 0


@pytest.mark.asyncio
async def test_flat_order_acceptance_links_order_metadata():
    executor = _executor_with_order_metadata()
    executor.kalshi_client = _FlatKalshiClient()

    await executor._process_order({
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "buy",
        "price": 50,
        "size": 5,
        "edge": 0.05,
        "pinnacle_price": 0.60,
        "kalshi_price": 0.50,
        "client_order_id": "entry-1",
    })

    assert executor.position_manager.added == []
    assert "entry-1" in executor.pending_client_order_ids
    assert executor.trade_metadata["entry-1"]["order_id"] == "exchange-order-1"
    assert executor.order_metadata_by_order_id["exchange-order-1"] is executor.trade_metadata["entry-1"]


@pytest.mark.asyncio
async def test_latency_orders_are_submitted_as_ioc_limits():
    executor = _executor_with_order_metadata()
    executor.kalshi_client = _CapturingKalshiClient()

    await executor._process_order({
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "buy",
        "price": 50,
        "size": 5,
        "edge": 0.05,
        "pinnacle_price": 0.60,
        "kalshi_price": 0.50,
        "client_order_id": "entry-1",
    })

    assert executor.kalshi_client.created_order_kwargs["order_type"] == "limit"
    assert executor.kalshi_client.created_order_kwargs["yes_price"] == 50
    assert executor.kalshi_client.created_order_kwargs["time_in_force"] == "immediate_or_cancel"


class _MetricsTracker:
    def __init__(self):
        self.open_trades = {}
        self.entries = []
        self.pending_writes = 0

    async def record_trade_entry(self, **kwargs):
        self.entries.append(kwargs)

    async def _maybe_write(self):
        return


@pytest.mark.asyncio
async def test_partial_ioc_entry_fill_sizes_position_not_requested_quantity():
    """IOC entries may partially fill; exposure and exits must follow actual fills."""
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=500,
    )
    await manager.reserve_pending_order(
        client_order_id="entry-1",
        ticker="TEST-MARKET",
        side="yes",
        action="buy",
        size=10,
        price=50,
        edge=0.05,
        max_pending_orders=10,
        kelly_fraction=1.0,
    )

    metrics = _MetricsTracker()
    executor = object.__new__(TradeExecutor)
    executor.position_manager = manager
    executor.metrics_tracker = metrics
    executor.trade_metadata = {
        "entry-1": {
            "client_order_id": "entry-1",
            "order_id": "order-1",
            "ticker": "TEST-MARKET",
            "side": "yes",
            "action": "buy",
            "price": 50,
            "quantity": 10,
            "edge": 0.05,
            "pinnacle_price": 0.60,
            "kalshi_price": 0.50,
            "filled_size": 0,
            "fees_paid": 0.0,
            "exit_monitor": None,
        }
    }
    executor.order_metadata_by_order_id = {
        "order-1": executor.trade_metadata["entry-1"]
    }
    executor.unmatched_fills_by_order_id = {}
    executor.unmatched_fill_ids = set()
    executor.processed_fill_ids = set()
    executor.pending_lock = __import__("asyncio").Lock()
    executor.pending_client_order_ids = {"entry-1": (time.time(), 0)}
    executor.fill_mismatch_count = 0
    executor.fill_mismatch_callbacks = []
    executor._fee_config_value = lambda name, default: default

    await executor._apply_fill_update({
        "type": "fill",
        "msg": {
            "trade_id": "fill-partial-1",
            "order_id": "order-1",
            "market_ticker": "TEST-MARKET",
            "outcome_side": "yes",
            "book_side": "bid",
            "count_fp": "4.00",
            "yes_price_dollars": "0.5000",
            "fee_cost": "0.00",
        },
    })

    position = await manager.get_position("TEST-MARKET", side="yes")
    pending = await manager.get_pending_orders()
    metadata = executor.trade_metadata["entry-1"]

    assert position["size"] == 4
    assert pending[0]["size"] == 6
    assert metadata["filled_size"] == 4
    assert metadata["quantity"] == 10
    assert metrics.entries[0]["quantity"] == 4
    assert "entry-1" in executor.pending_client_order_ids
    assert "entry-1" in executor.trade_metadata


@pytest.mark.asyncio
async def test_failed_fill_effect_resumes_without_duplicating_position():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=500,
    )
    await manager.reserve_pending_order(
        client_order_id="entry-1",
        ticker="TEST-MARKET",
        side="yes",
        action="buy",
        size=4,
        price=50,
        edge=0.10,
        max_pending_orders=10,
        kelly_fraction=1.0,
    )

    executor = object.__new__(TradeExecutor)
    executor.position_manager = manager
    executor.metrics_tracker = _MetricsTracker()
    executor.trade_metadata = {
        "entry-1": {
            "client_order_id": "entry-1",
            "order_id": "order-1",
            "ticker": "TEST-MARKET",
            "side": "yes",
            "action": "buy",
            "price": 50,
            "quantity": 4,
            "edge": 0.05,
            "pinnacle_price": 0.60,
            "kalshi_price": 0.50,
            "filled_size": 0,
            "fees_paid": 0.0,
            "exit_monitor": None,
        }
    }
    executor.order_metadata_by_order_id = {"order-1": executor.trade_metadata["entry-1"]}
    executor.unmatched_fills_by_order_id = {}
    executor.unmatched_fill_ids = set()
    executor.processed_fill_ids = set()
    executor._fill_effect_states = {}
    executor.pending_lock = __import__("asyncio").Lock()
    executor.pending_client_order_ids = {"entry-1": (time.time(), 0)}
    executor.fill_mismatch_count = 0
    executor.fill_mismatch_callbacks = []
    executor._fee_config_value = lambda name, default: default

    attempts = 0

    async def fail_metrics_once(_self, *args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("injected metrics failure")

    executor._record_entry_metrics_fill = types.MethodType(fail_metrics_once, executor)
    fill = {
        "type": "fill",
        "msg": {
            "trade_id": "fill-retry-1",
            "order_id": "order-1",
            "market_ticker": "TEST-MARKET",
            "outcome_side": "yes",
            "book_side": "bid",
            "count_fp": "4.00",
            "yes_price_dollars": "0.5000",
            "fee_cost": "0.00",
        },
    }

    with pytest.raises(RuntimeError, match="injected metrics failure"):
        await executor._apply_fill_update(fill)

    position = await manager.get_position("TEST-MARKET", side="yes")
    assert position["size"] == 4
    assert "fill-retry-1" not in executor.processed_fill_ids

    await executor._apply_fill_update(fill)

    position = await manager.get_position("TEST-MARKET", side="yes")
    assert position["size"] == 4
    assert executor.trade_metadata["entry-1"]["filled_size"] == 4
    assert "fill-retry-1" in executor.processed_fill_ids
    assert "fill-retry-1" not in executor._fill_effect_states


@pytest.mark.asyncio
async def test_timed_out_accepted_order_is_canceled_and_reservation_released():
    executor = _executor_with_order_metadata()
    metadata = executor.trade_metadata["entry-1"]
    metadata["order_id"] = "exchange-order-1"
    metadata["accepted_at"] = time.time() - 120
    executor.order_metadata_by_order_id = {"exchange-order-1": metadata}

    await executor._cancel_timed_out_order("entry-1", metadata)

    assert executor.kalshi_client.canceled == ["exchange-order-1"]
    assert executor.position_manager.released == [("entry-1", None)]
    assert "entry-1" not in executor.pending_client_order_ids
    assert "entry-1" not in executor.trade_metadata


@pytest.mark.asyncio
async def test_reconcile_positions_replaces_local_positions_from_kalshi_snapshot():
    class ReconcileClient:
        async def get_positions(self):
            return {
                "positions": [
                    {
                        "market_ticker": "KXNBA-26MAY11GSWLAL-GSW",
                        "yes_position": 3,
                        "avg_entry_price": 0.42,
                    }
                ]
            }

    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=500,
    )
    executor = object.__new__(TradeExecutor)
    executor.kalshi_client = ReconcileClient()
    executor.position_manager = manager
    executor.dry_run = False

    reconciled = await executor.reconcile_positions()
    positions = await manager.get_all_positions()

    assert reconciled == 1
    assert positions == [
        {
            "ticker": "KXNBA-26MAY11GSWLAL-GSW",
            "side": "yes",
            "size": 3,
            "entry_price": 42,
            "entry_edge": 0.0,
            "entry_time": positions[0]["entry_time"],
            "realized_pnl": 0.0,
            "pinnacle_target_price": None,
            "client_order_id": None,
        }
    ]


@pytest.mark.asyncio
async def test_startup_reconciliation_rebuilds_exchange_state():
    class ReconcileClient:
        async def get_orders(self, status=None):
            assert status == "open"
            return {
                "orders": [
                    {
                        "order_id": "order-open-1",
                        "client_order_id": "entry-open-1",
                        "market_ticker": "KXNBA-26MAY11GSWLAL-GSW",
                        "outcome_side": "yes",
                        "book_side": "bid",
                        "remaining_count": 4,
                        "yes_price": 51,
                        "status": "open",
                        "created_time": 1_765_000_000,
                    }
                ]
            }

        async def get_positions(self):
            return {
                "positions": [
                    {
                        "market_ticker": "KXNBA-26MAY11GSWLAL-GSW",
                        "yes_position": 2,
                        "avg_entry_price": 0.47,
                    }
                ]
            }

        async def get_fills(self, limit=100):
            assert limit == 100
            return {
                "fills": [
                    {
                        "trade_id": "fill-before-restart",
                        "order_id": "old-order",
                        "outcome_side": "yes",
                        "book_side": "bid",
                        "count_fp": "2.00",
                    }
                ]
            }

        async def get_balance(self):
            return {"balance": 12345, "portfolio_value": 12500}

    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=500,
    )
    executor = object.__new__(TradeExecutor)
    executor.kalshi_client = ReconcileClient()
    executor.position_manager = manager
    executor.dry_run = False
    executor.pending_lock = __import__("asyncio").Lock()
    executor.pending_client_order_ids = {"stale-local-order": (0.0, 0)}
    executor.trade_metadata = {"stale-local-order": {"order_id": "stale-exchange-order"}}
    executor.order_metadata_by_order_id = {"stale-exchange-order": executor.trade_metadata["stale-local-order"]}
    executor.unmatched_fills_by_order_id = {"stale-exchange-order": [{"stale": True}]}
    executor.unmatched_fill_ids = {"stale-fill"}
    executor.processed_fill_ids = set()
    executor._trade_metadata_max_size = 10000
    executor.account_balance = None
    executor.last_reconciliation = {}

    summary = await executor.reconcile_state()
    positions = await manager.get_all_positions()
    pending_orders = await manager.get_pending_orders()

    assert summary["positions"] == 1
    assert summary["open_orders"] == 1
    assert summary["recent_fills"] == 1
    assert executor.account_balance == {"balance": 12345, "portfolio_value": 12500}
    assert positions[0]["ticker"] == "KXNBA-26MAY11GSWLAL-GSW"
    assert positions[0]["size"] == 2
    assert pending_orders == [
        {
            "client_order_id": "entry-open-1",
            "ticker": "KXNBA-26MAY11GSWLAL-GSW",
            "side": "yes",
            "action": "buy",
            "size": 4,
            "price": 51,
            "edge": 0.0,
            "exposure": 2.04,
            "correlation_key": "KXNBA-26MAY11GSWLAL",
            "created_at": pending_orders[0]["created_at"],
            "reconciled_from_exchange": True,
        }
    ]
    assert executor.pending_client_order_ids == {"entry-open-1": (1_765_000_000, 0)}
    assert set(executor.trade_metadata) == {"entry-open-1"}
    assert set(executor.order_metadata_by_order_id) == {"order-open-1"}
    assert executor.unmatched_fills_by_order_id == {}
    assert executor.unmatched_fill_ids == set()
    assert "fill-before-restart" in executor.processed_fill_ids


@pytest.mark.asyncio
async def test_startup_reconciliation_infers_open_exit_from_position_side():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=500,
    )
    executor = object.__new__(TradeExecutor)
    executor.position_manager = manager

    parsed = executor._extract_open_exchange_order(
        {
            "order_id": "exit-order-1",
            "client_order_id": "exit-1",
            "market_ticker": "KXNBA-26MAY11GSWLAL-GSW",
            "outcome_side": "no",
            "book_side": "ask",
            "remaining_count": 2,
            "yes_price": 60,
            "status": "open",
        },
        {"KXNBA-26MAY11GSWLAL-GSW": "yes"},
    )

    assert parsed["side"] == "yes"
    assert parsed["action"] == "sell"


@pytest.mark.asyncio
async def test_startup_reconciliation_converts_no_order_yes_book_price():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=1000,
        max_correlated_exposure=500,
    )
    executor = object.__new__(TradeExecutor)
    executor.position_manager = manager

    parsed = executor._extract_open_exchange_order(
        {
            "order_id": "entry-no-order-1",
            "client_order_id": "entry-no-1",
            "market_ticker": "KXNBA-26MAY11GSWLAL-GSW",
            "outcome_side": "no",
            "book_side": "ask",
            "remaining_count": 2,
            "yes_price": 60,
            "status": "open",
        },
        {},
    )

    assert parsed["side"] == "no"
    assert parsed["action"] == "buy"
    assert parsed["price"] == 40
