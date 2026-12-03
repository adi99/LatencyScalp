"""TradeExecutor fills: direction, real fills, partial exits, payloads."""
import copy
import time
import types
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from tests.factories import make_executor
from tests.ledger_stub import LedgerStub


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
    return executor


class TestExecutorFillDirection:
    @pytest.mark.asyncio
    async def test_canonical_fill_direction_opens_position_with_canonical_fields(self):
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
    async def test_no_fill_yes_book_price_is_converted_to_no_contract_price(self):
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
    async def test_completed_entry_fill_clears_pending_tracking_but_keeps_trade_metadata(self):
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
    async def test_canonical_fill_direction_closes_position_with_canonical_fields(self):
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
    async def test_missing_canonical_fill_direction_is_rejected(self):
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
    async def test_mismatched_canonical_direction_is_rejected(self):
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
    async def test_mismatched_canonical_direction_notifies_callbacks(self):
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


class _PositionManager_executor_real_fills:
    async def urgent_entry_block_reason(self, ticker):
        return None

    async def entry_cash_budget_covers(self, client_order_id):
        return client_order_id == 'entry-1'

    def __init__(self):
        self.added = []
        self.released = []

    async def add_position(self, **kwargs):
        self.added.append(kwargs)

    async def release_pending_order(self, client_order_id, filled_size=None):
        self.released.append((client_order_id, filled_size))

    async def get_pending_orders(self):
        return [{"client_order_id": "entry-1", "ticker": "TEST-MARKET", "side": "yes",
                 "action": "buy", "size": 5, "price": 50}]


def _executor_with_order_metadata():
    executor = make_executor()
    executor.ledger = LedgerStub()
    executor._fill_effect_states = {}
    executor.kalshi_client = _KalshiClient()
    executor.position_manager = _PositionManager_executor_real_fills()
    executor.submissions_enabled = True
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


class _MetricsTracker_executor_real_fills:
    def __init__(self):
        self.open_trades = {}
        self.entries = []
        self.pending_writes = 0

    async def record_trade_entry(self, **kwargs):
        self.entries.append(kwargs)

    async def _maybe_write(self):
        return


class TestExecutorRealFills:
    @pytest.mark.asyncio
    async def test_order_acceptance_does_not_create_position_or_clear_pending_tracking(self):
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
    async def test_flat_order_acceptance_links_order_metadata(self):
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
    async def test_latency_orders_are_submitted_as_ioc_limits(self):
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

    @pytest.mark.asyncio
    async def test_partial_ioc_entry_fill_sizes_position_not_requested_quantity(self):
        """IOC entries may partially fill; exposure and exits must follow actual fills."""
        manager = PositionManager(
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
        )

        metrics = _MetricsTracker_executor_real_fills()
        executor = make_executor()
        executor.ledger = LedgerStub()
        executor._fill_effect_states = {}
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
    async def test_failed_fill_effect_rolls_back_before_retry(self):
        manager = PositionManager(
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
        )

        executor = make_executor()
        executor.ledger = LedgerStub()
        executor._fill_effect_states = {}
        executor.position_manager = manager
        executor.metrics_tracker = _MetricsTracker_executor_real_fills()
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
        assert position is None
        assert (await manager.get_pending_orders())[0]["size"] == 4
        assert "fill-retry-1" not in executor.processed_fill_ids

        await executor._apply_fill_update(fill)

        position = await manager.get_position("TEST-MARKET", side="yes")
        assert position["size"] == 4
        assert executor.trade_metadata["entry-1"]["filled_size"] == 4
        assert "fill-retry-1" in executor.processed_fill_ids
        assert "fill-retry-1" not in executor._fill_effect_states

    @pytest.mark.asyncio
    async def test_timed_out_accepted_order_is_canceled_and_reservation_released(self):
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
    @pytest.mark.parametrize('resting_status', ['resting', 'open'])
    async def test_startup_reconciliation_rejects_exchange_state_missing_from_ledger(self, resting_status):
        class ReconcileClient:
            async def get_orders(self, status=None):
                assert status == "resting"
                return {
                    "orders": [
                        {
                            "order_id": "order-open-1",
                            "client_order_id": "entry-open-1",
                            "ticker": "KXNBA-26MAY11GSWLAL-GSW",
                            "outcome_side": "yes",
                            "book_side": "bid",
                            "remaining_count_fp": 4,
                            "yes_price_dollars": "0.51",
                            "status": resting_status,
                            "created_time": 1_765_000_000,
                        }
                    ]
                }

            async def get_positions(self):
                return {
                    "positions": [
                        {
                            "ticker": "KXNBA-26MAY11GSWLAL-GSW",
                            "position_fp": "2.00",
                            "market_exposure_dollars": "0.94",
                        }
                    ]
                }

            async def get_fills(self, limit):
                assert limit == 1000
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
            max_total_exposure=1000,
            max_correlated_exposure=500,
        )
        executor = make_executor()
        executor.ledger = LedgerStub()
        executor._fill_effect_states = {}
        executor.kalshi_client = ReconcileClient()
        executor.position_manager = manager
        executor.submissions_enabled = True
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

        message = 'Ledger/exchange position mismatch' if resting_status == 'resting' else 'Invalid Kalshi resting order'
        with pytest.raises(RuntimeError, match=message):
            await executor.reconcile_state()

        assert await manager.get_all_positions() == []
        if resting_status != 'resting':
            assert not executor.ledger.reconciliations
            return
        summary, discrepancies = executor.ledger.reconciliations[-1]
        assert summary["status"] == "discrepancy"
        assert discrepancies[0]["ledger_size"] == 0
        assert discrepancies[0]["exchange_size"] == 2

    @pytest.mark.asyncio
    async def test_startup_reconciliation_infers_open_exit_from_position_side(self):
        manager = PositionManager(
            max_total_exposure=1000,
            max_correlated_exposure=500,
        )
        executor = make_executor()
        executor.ledger = LedgerStub()
        executor._fill_effect_states = {}
        executor.position_manager = manager

        parsed = executor._extract_open_exchange_order(
            {
                "order_id": "exit-order-1",
                "client_order_id": "exit-1",
                "ticker": "KXNBA-26MAY11GSWLAL-GSW",
                "outcome_side": "no",
                "book_side": "ask",
                "remaining_count_fp": 2,
                "yes_price_dollars": "0.6000",
                "status": "resting",
            },
            {"KXNBA-26MAY11GSWLAL-GSW": "yes"},
        )

        assert parsed["side"] == "yes"
        assert parsed["action"] == "sell"

    @pytest.mark.asyncio
    async def test_startup_reconciliation_converts_no_order_yes_book_price(self):
        manager = PositionManager(
            max_total_exposure=1000,
            max_correlated_exposure=500,
        )
        executor = make_executor()
        executor.ledger = LedgerStub()
        executor._fill_effect_states = {}
        executor.position_manager = manager

        parsed = executor._extract_open_exchange_order(
            {
                "order_id": "entry-no-order-1",
                "client_order_id": "entry-no-1",
                "ticker": "KXNBA-26MAY11GSWLAL-GSW",
                "outcome_side": "no",
                "book_side": "ask",
                "remaining_count_fp": 2,
                "yes_price_dollars": "0.6000",
                "status": "resting",
            },
            {},
        )

        assert parsed["side"] == "no"
        assert parsed["action"] == "buy"
        assert parsed["price"] == 40


class TestPartialExitMetrics:
    """Test that partial exits are correctly recorded in trade metrics."""

    @pytest.fixture
    def mock_kalshi_client(self):
        """Mock Kalshi client."""
        client = AsyncMock()
        client.on_fill = MagicMock()
        client.on_order_update = MagicMock()
        client.create_order = AsyncMock(return_value={'order_id': 'test-order-123'})
        return client

    @pytest.mark.asyncio
    async def test_partial_exit_metrics_recorded_separately(self, mock_kalshi_client, tmp_path):
        """Test that partial exits are recorded as separate trades with correct prices."""
    
        # Setup
        metrics_file = tmp_path / "test_metrics.json"
        position_manager = PositionManager(
            max_total_exposure=1000,
            max_correlated_exposure=500
        )
        executor = TradeExecutor(
            kalshi_client=mock_kalshi_client,
            position_manager=position_manager,
            ledger=LedgerStub(),
            submissions_enabled=True,
            metrics_file=str(metrics_file)
        )
    
        # Simulate entry: buy 10 contracts at 50 cents
        entry_client_order_id = 'entry-order-1'
        await position_manager.add_position(
            ticker='TEST-MARKET',
            side='yes',
            size=10,
            price=50,
            edge=0.05,
            client_order_id=entry_client_order_id
        )
    
        await executor.metrics_tracker.record_trade_entry(
            trade_id=entry_client_order_id,
            market_ticker='TEST-MARKET',
            side='yes',
            entry_price=50,
            quantity=10,
            edge=0.05,
            pinnacle_price=0.55,
            kalshi_price=0.50
        )
    
        # Store entry metadata
        executor._store_order_metadata(
            client_order_id=entry_client_order_id,
            metadata={
                'client_order_id': entry_client_order_id,
                'ticker': 'TEST-MARKET',
                'side': 'yes',
                'action': 'buy',
                'price': 50,
                'quantity': 10,
                'edge': 0.05,
                'pinnacle_price': 0.55,
                'kalshi_price': 0.50,
                'filled_size': 10,
                'fees_paid': 0.20  # Entry fees
            }
        )
    
        # First partial exit: sell 5 at 60 cents
        exit1_client_order_id = 'exit-order-1'
        executor._store_order_metadata(
            client_order_id=exit1_client_order_id,
            metadata={
                'client_order_id': exit1_client_order_id,
                'ticker': 'TEST-MARKET',
                'side': 'yes',
                'action': 'sell',
                'price': 60,
                'quantity': 5,
                'fees_paid': 0.10,  # Exit fees
                'close_reason': 'convergence'
            }
        )
    
        # Simulate first partial exit fill
        position_before = await position_manager.get_position('TEST-MARKET', side='yes')
        pnl1 = await position_manager.close_position(
            ticker='TEST-MARKET',
            exit_price=60,
            size=5,
            side='yes'
        )
        position_after = await position_manager.get_position('TEST-MARKET', side='yes')
    
        # Record first partial exit metrics
        entry_metadata = executor.trade_metadata.get(entry_client_order_id)
        exit1_metadata = executor.trade_metadata.get(exit1_client_order_id)
    
        entry_size = position_before.get('size', 5)
        exit_proportion = 5 / entry_size
        entry_fees = entry_metadata.get('fees_paid', 0.0) * exit_proportion
        exit_fees = exit1_metadata.get('fees_paid', 0.0)
        total_fees1 = entry_fees + exit_fees
    
        await executor.metrics_tracker.record_partial_exit(
            trade_id=entry_client_order_id,
            exit_price=60,
            exit_size=5,
            total_size=entry_size,
            fees_paid=total_fees1,
            pnl=pnl1,
            close_reason='convergence'
        )
    
        # Update remaining entry fees
        remaining_proportion = 1.0 - exit_proportion
        entry_metadata['fees_paid'] = entry_metadata.get('fees_paid', 0.0) * remaining_proportion
    
        # Second partial exit: sell remaining 5 at 55 cents
        exit2_client_order_id = 'exit-order-2'
        executor._store_order_metadata(
            client_order_id=exit2_client_order_id,
            metadata={
                'client_order_id': exit2_client_order_id,
                'ticker': 'TEST-MARKET',
                'side': 'yes',
                'action': 'sell',
                'price': 55,
                'quantity': 5,
                'fees_paid': 0.08,
                'close_reason': 'timeout'
            }
        )
    
        # Simulate second partial exit fill
        position_before2 = await position_manager.get_position('TEST-MARKET', side='yes')
        pnl2 = await position_manager.close_position(
            ticker='TEST-MARKET',
            exit_price=55,
            size=5,
            side='yes'
        )
        position_after2 = await position_manager.get_position('TEST-MARKET', side='yes')
    
        # Record second partial exit metrics
        exit2_metadata = executor.trade_metadata.get(exit2_client_order_id)
    
        entry_size2 = position_before2.get('size', 5)
        exit_proportion2 = 5 / entry_size2
        entry_fees2 = entry_metadata.get('fees_paid', 0.0) * exit_proportion2
        exit_fees2 = exit2_metadata.get('fees_paid', 0.0)
        total_fees2 = entry_fees2 + exit_fees2
    
        await executor.metrics_tracker.record_partial_exit(
            trade_id=entry_client_order_id,
            exit_price=55,
            exit_size=5,
            total_size=entry_size2,
            fees_paid=total_fees2,
            pnl=pnl2,
            close_reason='timeout'
        )
    
        # Verify metrics
        tracker = executor.metrics_tracker
        closed = [t for t in tracker.trades if t.pnl is not None]
        stats = {'total_trades': len(closed), 'open_trades': len(tracker.open_trades),
                 'total_pnl': round(sum(t.pnl for t in closed), 2)}
    
        # Should have 2 closed trades (one for each partial exit)
        assert stats['total_trades'] == 2, f"Expected 2 trades, got {stats['total_trades']}"
    
        # Verify individual trade records
        trades = executor.metrics_tracker.trades
        assert len(trades) == 2, f"Expected 2 trade records, got {len(trades)}"
    
        # First exit: 5 contracts at 60 cents
        trade1 = trades[0]
        assert trade1.exit_price == 60, f"First exit price should be 60, got {trade1.exit_price}"
        assert trade1.quantity == 5, f"First exit quantity should be 5, got {trade1.quantity}"
        assert trade1.close_reason == 'convergence'
        # P&L = gross exit P&L minus proportionally allocated fees
        expected_pnl1 = ((60 - 50) * 5 / 100.0) - total_fees1
        assert abs(trade1.pnl - expected_pnl1) < 0.01, \
            f"First exit P&L should be ~${expected_pnl1:.2f}, got ${trade1.pnl:.2f}"
    
        # Second exit: 5 contracts at 55 cents
        trade2 = trades[1]
        assert trade2.exit_price == 55, f"Second exit price should be 55, got {trade2.exit_price}"
        assert trade2.quantity == 5, f"Second exit quantity should be 5, got {trade2.quantity}"
        assert trade2.close_reason == 'timeout'
        # P&L = gross exit P&L minus proportionally allocated fees
        expected_pnl2 = ((55 - 50) * 5 / 100.0) - total_fees2
        assert abs(trade2.pnl - expected_pnl2) < 0.01, \
            f"Second exit P&L should be ~${expected_pnl2:.2f}, got ${trade2.pnl:.2f}"
    
        # Total P&L should be sum of both exits
        total_pnl = stats['total_pnl']
        expected_total = expected_pnl1 + expected_pnl2
        assert abs(total_pnl - expected_total) < 0.01, \
            f"Total P&L should be ~${expected_total:.2f}, got ${total_pnl:.2f}"
    
        # Position should be fully closed
        assert position_after2 is None, "Position should be fully closed after second exit"
    
        # No open trades should remain
        assert stats['open_trades'] == 0, f"Expected 0 open trades, got {stats['open_trades']}"

    @pytest.mark.asyncio
    async def test_full_exit_still_works(self, mock_kalshi_client, tmp_path):
        """Test that full exits (non-partial) still work correctly."""
    
        # Setup
        metrics_file = tmp_path / "test_metrics2.json"
        position_manager = PositionManager(
            max_total_exposure=1000,
            max_correlated_exposure=500
        )
        executor = TradeExecutor(
            kalshi_client=mock_kalshi_client,
            position_manager=position_manager,
            ledger=LedgerStub(),
            submissions_enabled=True,
            metrics_file=str(metrics_file)
        )
    
        # Entry: buy 10 contracts at 50 cents
        entry_client_order_id = 'entry-order-2'
        await position_manager.add_position(
            ticker='TEST-MARKET-2',
            side='no',
            size=10,
            price=50,
            edge=0.03,
            client_order_id=entry_client_order_id
        )
    
        await executor.metrics_tracker.record_trade_entry(
            trade_id=entry_client_order_id,
            market_ticker='TEST-MARKET-2',
            side='no',
            entry_price=50,
            quantity=10,
            edge=0.03,
            pinnacle_price=0.55,
            kalshi_price=0.50
        )
    
        executor._store_order_metadata(
            client_order_id=entry_client_order_id,
            metadata={
                'client_order_id': entry_client_order_id,
                'ticker': 'TEST-MARKET-2',
                'side': 'no',
                'action': 'buy',
                'price': 50,
                'quantity': 10,
                'fees_paid': 0.20
            }
        )
    
        # Full exit: sell all 10 at 58 cents
        exit_client_order_id = 'exit-order-3'
        executor._store_order_metadata(
            client_order_id=exit_client_order_id,
            metadata={
                'client_order_id': exit_client_order_id,
                'ticker': 'TEST-MARKET-2',
                'side': 'no',
                'action': 'sell',
                'price': 58,
                'quantity': 10,
                'fees_paid': 0.15,
                'close_reason': 'convergence'
            }
        )
    
        # Simulate full exit
        position_before = await position_manager.get_position('TEST-MARKET-2', side='no')
        pnl = await position_manager.close_position(
            ticker='TEST-MARKET-2',
            exit_price=58,
            size=10,
            side='no'
        )
        position_after = await position_manager.get_position('TEST-MARKET-2', side='no')
    
        # Record full exit
        entry_metadata = executor.trade_metadata.get(entry_client_order_id)
        exit_metadata = executor.trade_metadata.get(exit_client_order_id)
    
        entry_size = position_before.get('size', 10)
        exit_proportion = 10 / entry_size
        entry_fees = entry_metadata.get('fees_paid', 0.0) * exit_proportion
        exit_fees = exit_metadata.get('fees_paid', 0.0)
        total_fees = entry_fees + exit_fees
    
        await executor.metrics_tracker.record_partial_exit(
            trade_id=entry_client_order_id,
            exit_price=58,
            exit_size=10,
            total_size=entry_size,
            fees_paid=total_fees,
            pnl=pnl,
            close_reason='convergence'
        )
    
        # Verify
        tracker = executor.metrics_tracker
        closed = [t for t in tracker.trades if t.pnl is not None]
        stats = {'total_trades': len(closed), 'open_trades': len(tracker.open_trades),
                 'total_pnl': round(sum(t.pnl for t in closed), 2)}
        assert stats['total_trades'] == 1
        assert stats['open_trades'] == 0
    
        trade = executor.metrics_tracker.trades[0]
        assert trade.exit_price == 58
        assert trade.quantity == 10
        assert position_after is None


class TestCurrentPayloadSchema:
    """Only documented current exchange fields participate in accounting."""

    @pytest.mark.parametrize('payload', [
        {'yes_price': 50}, {'price': '.50'}, {'yes_price_dollars_fp': '.50'},
        {'limit_price': 50},
    ])
    def test_obsolete_price_aliases_are_not_interpreted(self, payload):
        executor = make_executor()
        assert executor._extract_fill_price(payload, 'yes') is None

    def test_documented_rest_and_v2_quantities(self):
        executor = make_executor()
        assert executor._extract_order_remaining_size({'remaining_count_fp': '.25'}) == .25
        assert executor._extract_order_remaining_size({'remaining_count': '.25'}) == 0
        assert executor._terminal_fill_count({'fill_count_fp': '.75'}) == .75
        assert executor._terminal_fill_count({'fill_count': '.75'}) == .75
        assert executor._terminal_fill_count({'filled_count': 1}) is None
        assert executor._extract_order_remaining_size({'quantity': 10, 'executed_count': 2}) == 0

    def test_price_and_fee_aliases_cannot_override_current_fields(self):
        executor = make_executor()
        assert executor._extract_fill_price({'yes_price': 80, 'yes_price_dollars': '.5050'}, 'yes') == 50.5
        assert executor._extract_reported_fill_fee({'fee_cost': '.012', 'fee_cost_dollars': '10'}) == .012
        assert executor._extract_reported_fill_fee({'fee_cost_dollars': '10'}) is None
