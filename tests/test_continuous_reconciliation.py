"""Continuous ledger/exchange reconciliation and lag classification."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.kalshi.async_client import KalshiAsyncClient
from src.storage.ledger import TransactionalLedger
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from tests.factories import make_kalshi_client


def _as_of(seconds_from_now=0):
    return {
        "as_of_time": (
            datetime.now(timezone.utc) + timedelta(seconds=seconds_from_now)
        ).isoformat()
    }


def _position(size="2.00", exposure="1.00"):
    return {
        "ticker": "TEST-MARKET",
        "position_fp": size,
        "market_exposure_dollars": exposure,
    }


async def _executor(*, positions=None, orders=None, fills=None, balance=None):
    client = SimpleNamespace(
        get_user_data_timestamp=AsyncMock(return_value=_as_of()),
        get_positions=AsyncMock(return_value={"positions": positions or []}),
        get_orders=AsyncMock(return_value={"orders": orders or []}),
        get_fills=AsyncMock(return_value={"fills": fills or []}),
        get_balance=AsyncMock(return_value=balance or {
            "balance": 10_000, "portfolio_value": 0,
        }),
        block_new_entries=Mock(),
    )
    ledger = TransactionalLedger("sqlite+aiosqlite:///:memory:")
    await ledger.initialize()
    manager = PositionManager(1000, 300)
    executor = TradeExecutor(
        client, manager, ledger, submissions_enabled=True,
        metrics_file=".ledger-test-data/reconciliation-metrics.json",
    )
    executor.reconciliation_lag_timeout_seconds = 0
    return executor


@pytest.mark.asyncio
async def test_client_exposes_user_data_timestamp_through_rate_limiter():
    client = make_kalshi_client()
    client.client = SimpleNamespace(
        get_user_data_timestamp=AsyncMock(return_value=SimpleNamespace(
            to_dict=lambda: {"as_of_time": "2026-09-23T12:00:00Z"}
        ))
    )
    client._update_activity = Mock()

    async def execute(operation, **kwargs):
        assert kwargs["path"] == "/exchange/user_data_timestamp"
        return await operation()

    client._execute_with_rate_limit = execute

    assert await client.get_user_data_timestamp() == {
        "as_of_time": "2026-09-23T12:00:00Z"
    }


@pytest.mark.asyncio
async def test_stale_user_data_classifies_position_difference_as_expected_lag():
    executor = await _executor(positions=[_position()])
    executor._latest_user_event_ts = datetime.now(timezone.utc).timestamp()
    executor.kalshi_client.get_user_data_timestamp.return_value = _as_of(-30)

    summary = await executor.run_continuous_reconciliation_once()

    assert summary["status"] == "expected_lag"
    assert summary["user_data_caught_up"] is False
    assert executor._entries_blocked is False
    assert summary["discrepancies"][0]["classification"] == "expected_lag"
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_caught_up_position_divergence_blocks_new_entries():
    executor = await _executor(positions=[_position()])

    summary = await executor.run_continuous_reconciliation_once()

    assert summary["status"] == "unsafe_divergence"
    assert executor._entries_blocked is True
    executor.kalshi_client.block_new_entries.assert_called_once()
    assert any(
        row["kind"] == "position_quantity_mismatch"
        for row in summary["discrepancies"]
    )
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_missing_exchange_fill_is_replayed_from_durable_order_intent():
    fill = {
        "fill_id": "fill-1",
        "trade_id": "fill-1",
        "order_id": "exchange-order-1",
        "ticker": "TEST-MARKET",
        "market_ticker": "TEST-MARKET",
        "outcome_side": "yes",
        "book_side": "bid",
        "count_fp": "2.00",
        "yes_price_dollars": "0.5000",
        "is_taker": True,
        "fee_cost": "0.00",
        "created_time": datetime.now(timezone.utc).isoformat(),
    }
    executor = await _executor(
        positions=[_position()],
        fills=[fill],
        balance={"balance": 10_000, "portfolio_value": 100},
    )
    order = {
        "client_order_id": "client-order-1",
        "order_id": "exchange-order-1",
        "ticker": "TEST-MARKET",
        "side": "yes",
        "action": "buy",
        "price": 50,
        "quantity": 2,
        "filled_size": 0,
        "fees_paid": 0,
        "edge": 0.10,
        "pinnacle_price": 0.60,
        "kalshi_price": 0.50,
        "status": "accepted",
    }
    await executor.position_manager.replace_pending_orders([order])
    await executor.ledger.sync_runtime_state(
        await executor.position_manager.export_durable_state(), [order]
    )

    summary = await executor.run_continuous_reconciliation_once()

    position = await executor.position_manager.get_position("TEST-MARKET", "yes")
    assert summary["status"] == "recoverable_drift"
    assert summary["fills_repaired"] == 1
    assert position["size"] == 2
    assert await executor.position_manager.get_pending_orders() == []
    assert "fill-1" in await executor.ledger.processed_fill_ids()
    assert executor._entries_blocked is False
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_orphan_reservation_is_unsafe_even_when_exchange_view_lags():
    executor = await _executor()
    await executor.position_manager.replace_pending_orders([{
        "client_order_id": "orphan", "ticker": "TEST-MARKET",
        "side": "yes", "action": "buy", "quantity": 1, "price": 40,
    }])
    await executor.ledger.sync_runtime_state(
        await executor.position_manager.export_durable_state(), []
    )
    executor._latest_user_event_ts = datetime.now(timezone.utc).timestamp()
    executor.kalshi_client.get_user_data_timestamp.return_value = _as_of(-30)

    summary = await executor.run_continuous_reconciliation_once()

    assert summary["status"] == "unsafe_divergence"
    assert executor._entries_blocked is True
    assert any(
        row["kind"] == "orphan_capital_reservation"
        for row in summary["discrepancies"]
    )
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_live_executor_starts_and_stops_reconciliation_daemon():
    executor = await _executor()

    await executor.start()
    task = executor.reconciliation_task

    assert task is not None
    assert not task.done()
    report = await executor.stop()
    assert report["safe_to_disconnect"] is True
    assert task.done()
    await executor.ledger.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(("age_seconds", "expected_status"), [
    (1, "expected_lag"),
    (TradeExecutor.PENDING_ORDER_TIMEOUT_SECONDS + 1, "unsafe_divergence"),
])
async def test_unresolved_submission_escalates_after_timeout(age_seconds, expected_status):
    executor = await _executor()
    order = {
        "client_order_id": "unresolved", "ticker": "TEST-MARKET",
        "side": "yes", "action": "buy", "quantity": 1, "price": 40,
        "created_at": datetime.now() - timedelta(seconds=age_seconds),
        "status": "pending",
    }
    await executor.position_manager.replace_pending_orders([order])
    await executor.ledger.sync_runtime_state(
        await executor.position_manager.export_durable_state(), [order]
    )

    summary = await executor.run_continuous_reconciliation_once()

    assert summary["status"] == expected_status
    assert executor._entries_blocked is (expected_status == "unsafe_divergence")
    await executor.ledger.close()
