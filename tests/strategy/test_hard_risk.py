"""Hard risk limits and production controls."""
import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.strategy.hard_risk import HardRiskController, HardRiskLimits
from src.utils.health_check import ControlPlaneServer
from tests.factories import make_executor, make_kalshi_client
from tests.strategy.executor.reconciliation_helpers import _fill
from tests.storage.ledger_helpers import _executor_unsent_order_cleanup as _executor


def _risk():
    return HardRiskController(HardRiskLimits(
        max_open_order_notional=Decimal("10"),
        max_open_order_count=2,
        max_contracts_per_minute=5,
        max_turnover=Decimal("20"),
        turnover_window_seconds=3600,
    ))


class TestProductionControls:
    def test_hard_risk_enforces_open_order_and_rolling_fill_limits(self):
        risk = _risk()
        pending = [{"action": "buy", "size": 10, "price": 50}]
        assert risk.reject_reason(size=11, price_cents=50, pending_orders=pending) == "max_open_order_notional"

        risk.record_fill("fill-1", 5, Decimal("20"))
        assert risk.reject_reason(size=1, price_cents=10, pending_orders=[]) == "max_contracts_per_minute"

    def test_hard_risk_fill_replay_is_idempotent(self):
        risk = _risk()
        risk.record_fill("fill-1", 2, Decimal("50"), timestamp=100)
        risk.record_fill("fill-1", 2, Decimal("50"), timestamp=100)
        snapshot = risk.snapshot([])
        # Old test timestamp is pruned rather than double-counted.
        assert snapshot["contracts_last_minute"] == 0

    @pytest.mark.asyncio
    async def test_control_plane_authenticates_mutating_routes_and_exposes_metrics(self):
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
    @pytest.mark.parametrize('sub,group,expected', [(7, 'group-1', (7, 'group-1')), (0, None, (0, None)), (7, None, (0, None)), (0, 'group-1', (0, None))])
    async def test_live_order_carries_selected_account_routing(self, sub, group, expected):
        from src.utils.account_routing import account_routing
        client = make_kalshi_client()
        client.remember_market_shard({'ticker': 'TEST', 'exchange_index': 0})
        client.order_group_state = {'exchange_index': 0, 'is_auto_cancel_enabled': True}
        client.subaccount, client.order_group_id = account_routing(sub, group)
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
        assert submitted["subaccount"] == expected[0]
        assert submitted.get("order_group_id") == expected[1]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('group', ['group-one', None])
    async def test_operator_kill_triggers_group_cancels_orders_and_is_exit_only(self, group):
        executor = make_executor()
        executor._entries_blocked = False
        executor._entry_block_reason = None
        executor._operator_paused = False
        executor._order_group_triggered = False
        executor.submissions_enabled = True
        executor.order_queue = asyncio.Queue()
        executor.kalshi_client = SimpleNamespace(
            order_group_id=group,
            block_new_entries=Mock(),
            discard_queued_entries=AsyncMock(return_value=[]),
            trigger_order_group=AsyncMock(),
            cancel_all_resting_orders=AsyncMock(return_value={"cancelled": ["order-1"], "failed": []}),
        )

        result = await executor.operator_kill()

        assert result == {"mode": "exit_only", "errors": []}
        if group:
            executor.kalshi_client.trigger_order_group.assert_awaited_once()
        else:
            executor.kalshi_client.trigger_order_group.assert_not_awaited()
        executor.kalshi_client.cancel_all_resting_orders.assert_awaited_once()


async def make_executor_pending_contract_capacity(limit=250):
    e = await _executor()
    e.hard_risk = HardRiskController(HardRiskLimits(Decimal('1000'), 10, limit, Decimal('5000')))
    return e


async def buy(e, key, size=100):
    return await e.execute_trade(ticker=key, side='yes', action='buy', price=50,
                                 size=size, edge=.5, sizing_edge=.5, client_order_id=key)


class TestPendingContractCapacity:
    """Pending buys reserve the same rolling capacity as committed fills."""

    @pytest.mark.asyncio
    async def test_concurrent_orders_cannot_overreserve_minute_capacity(self):
        e = await make_executor_pending_contract_capacity()
        try:
            results = await asyncio.gather(*(buy(e, f'ORDER-{i}') for i in range(3)))
            assert sum(result is not None for result in results) == 2
            assert sum(row['size'] for row in await e.position_manager.get_pending_orders()) == 200
        finally:
            await e.ledger.close()

    @pytest.mark.asyncio
    async def test_partial_fill_transfers_capacity_and_terminal_releases_only_remainder(self):
        e = await make_executor_pending_contract_capacity(100)
        try:
            assert await buy(e, 'TEST')
            m = e.trade_metadata['TEST']
            m['order_id'] = 'exchange-1'
            e.order_metadata_by_order_id['exchange-1'] = m
            fill = _fill(m, size=40)
            await e.handle_fill_update(fill)
            await e.handle_fill_update(fill)
            assert e.hard_risk.snapshot(await e.position_manager.get_pending_orders())['contracts_last_minute'] == 40
            assert await buy(e, 'OTHER', 1) is None
            e._note_terminal_order(m, {'fill_count_fp': '40.00'}, 'canceled')
            async with e._fill_state_lock():
                assert await e._finalize_terminal_order(m)
            assert await buy(e, 'OTHER', 60)
            assert await buy(e, 'THIRD', 1) is None
        finally:
            await e.ledger.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('fail_commit', [False, True])
    async def test_admission_waits_for_fill_transfer_or_rollback(self, fail_commit):
        e = await make_executor_pending_contract_capacity(100)
        entered, release = asyncio.Event(), asyncio.Event()
        original = e.ledger.commit_fill

        async def commit(**kwargs):
            entered.set()
            await release.wait()
            if fail_commit:
                raise RuntimeError('commit failed')
            return await original(**kwargs)

        try:
            await buy(e, 'TEST')
            m = e.trade_metadata['TEST']
            m['order_id'] = 'exchange-1'
            e.order_metadata_by_order_id['exchange-1'] = m
            e.ledger.commit_fill = commit
            filling = asyncio.create_task(e.handle_fill_update(_fill(m, size=40)))
            await entered.wait()
            admitting = asyncio.create_task(buy(e, 'OTHER', 40))
            await asyncio.sleep(0)
            assert not admitting.done()
            release.set()
            result = await asyncio.gather(filling, admitting, return_exceptions=True)
            assert result[1] is None
            assert isinstance(result[0], RuntimeError) == fail_commit
        finally:
            release.set()
            await e.ledger.close()

    @pytest.mark.asyncio
    async def test_submission_rechecks_activity_without_double_counting_own_reservation(self):
        e = await make_executor_pending_contract_capacity(100)
        try:
            await buy(e, 'TEST', 100)
            request = e.order_queue.get_nowait()
            assert await e._validate_entry_submission(request) is None
            e.hard_risk.record_fill('external-exit', 1, Decimal('50'))
            assert await e._validate_entry_submission(request) == 'max_contracts_per_minute'
        finally:
            await e.ledger.close()

    @pytest.mark.asyncio
    async def test_restored_pending_orders_keep_capacity_until_confirmed_release(self, monkeypatch):
        e = await make_executor_pending_contract_capacity(100)
        try:
            await buy(e, 'TEST', 100)
            state = await e.ledger.load_runtime_state()
            await e.position_manager.restore_durable_state(state)
            import time
            later = time.time() + 120
            monkeypatch.setattr('src.strategy.hard_risk.time.time', lambda: later)
            # Order age is not proof that the order cannot fill.
            assert await buy(e, 'OTHER', 1) is None
            m = e.trade_metadata['TEST']
            e._note_terminal_order(m, {'fill_count_fp': '0.00'}, 'canceled')
            async with e._fill_state_lock():
                assert await e._finalize_terminal_order(m)
            assert await buy(e, 'OTHER', 100)
        finally:
            await e.ledger.close()
