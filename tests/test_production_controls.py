from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock
import asyncio

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.strategy.hard_risk import HardRiskController, HardRiskLimits
from src.strategy.executor import TradeExecutor
from src.kalshi.async_client import KalshiAsyncClient
from src.utils.health_check import ControlPlaneServer


def _risk():
    return HardRiskController(HardRiskLimits(
        max_open_order_notional=Decimal("10"),
        max_open_order_count=2,
        max_contracts_per_minute=5,
        max_turnover=Decimal("20"),
        turnover_window_seconds=3600,
    ))


def test_hard_risk_enforces_open_order_and_rolling_fill_limits():
    risk = _risk()
    pending = [{"action": "buy", "size": 10, "price": 50}]
    assert risk.reject_reason(size=11, price_cents=50, pending_orders=pending) == "max_open_order_notional"

    risk.record_fill("fill-1", 5, Decimal("20"))
    assert risk.reject_reason(size=1, price_cents=10, pending_orders=[]) == "max_contracts_per_minute"


def test_hard_risk_fill_replay_is_idempotent():
    risk = _risk()
    risk.record_fill("fill-1", 2, Decimal("50"), timestamp=100)
    risk.record_fill("fill-1", 2, Decimal("50"), timestamp=100)
    snapshot = risk.snapshot([])
    # Old test timestamp is pruned rather than double-counted.
    assert snapshot["contracts_last_minute"] == 0


def test_order_group_status_fails_closed_in_production_but_tolerates_demo_mismatch():
    executor = object.__new__(TradeExecutor)
    executor.kalshi_client = SimpleNamespace(
        base_url="https://external-api.kalshi.com/trade-api/v2"
    )
    assert executor._order_group_is_triggered({"is_auto_cancel_enabled": False}) is True
    assert executor._order_group_is_triggered({"is_auto_cancel_enabled": True}) is False

    executor.kalshi_client.base_url = "https://external-api.demo.kalshi.co/trade-api/v2"
    assert executor._order_group_is_triggered({"is_auto_cancel_enabled": False}) is False
    assert executor._demo_order_group_status_warned is True


@pytest.mark.asyncio
async def test_control_plane_authenticates_mutating_routes_and_exposes_metrics():
    calls = []

    async def status():
        return {
            "ready": True, "not_ready_reasons": [], "metric_values": {
                "latency_scalp_ready": 1, "latency_scalp_active_alerts": 0,
            },
        }

    server = ControlPlaneServer(
        status_provider=status,
        pause_handler=lambda: calls.append("pause") or {"mode": "paused"},
        resume_handler=lambda: calls.append("resume") or {"mode": "active"},
        kill_handler=lambda: calls.append("kill") or {"mode": "exit_only"},
        auth_token="test-secret",
    )
    client = TestClient(TestServer(server.app))
    await client.start_server()
    try:
        assert (await client.get("/healthz")).status == 200
        assert (await client.get("/readyz")).status == 200
        assert (await client.post("/kill")).status == 401
        response = await client.post(
            "/kill", headers={"Authorization": "Bearer test-secret"}
        )
        assert response.status == 200
        assert calls == ["kill"]
        metrics = await (await client.get("/metrics")).text()
        assert "latency_scalp_ready 1.0" in metrics
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_live_order_carries_dedicated_subaccount_and_order_group():
    client = object.__new__(KalshiAsyncClient)
    client.subaccount = 7
    client.order_group_id = "group-1"
    client._entries_blocked = False
    client._closing = False
    client.client = SimpleNamespace(create_order_v2=AsyncMock(return_value=SimpleNamespace(
        to_dict=lambda: {"order": {"order_id": "order-1"}}
    )))
    client._update_activity = Mock()

    async def execute(operation, **_kwargs):
        return await operation()

    client._execute_with_rate_limit = execute
    result = await client.create_order(
        ticker="TEST", side="yes", action="buy", count=1,
        yes_price=50, client_order_id="client-1",
    )

    assert result["order"]["order_id"] == "order-1"
    submitted = client.client.create_order_v2.await_args.kwargs
    assert submitted["subaccount"] == 7
    assert submitted["order_group_id"] == "group-1"


@pytest.mark.asyncio
async def test_operator_kill_triggers_group_cancels_orders_and_is_exit_only():
    executor = object.__new__(TradeExecutor)
    executor._entries_blocked = False
    executor._entry_block_reason = None
    executor._operator_paused = False
    executor._order_group_triggered = False
    executor.submissions_enabled = True
    executor.order_queue = asyncio.Queue()
    executor.kalshi_client = SimpleNamespace(
        block_new_entries=Mock(),
        discard_queued_entries=AsyncMock(return_value=[]),
        trigger_order_group=AsyncMock(),
        cancel_all_resting_orders=AsyncMock(return_value={"cancelled": ["order-1"], "failed": []}),
    )

    result = await executor.operator_kill()

    assert result == {"mode": "exit_only", "errors": []}
    executor.kalshi_client.trigger_order_group.assert_awaited_once()
    executor.kalshi_client.cancel_all_resting_orders.assert_awaited_once()
