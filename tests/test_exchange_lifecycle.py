import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.strategy.lifecycle import (
    ExchangeLifecycle,
    ExchangeLifecycleState,
    ExchangeLifecycleSupervisor,
    InvalidLifecycleTransition,
)


def _active(machine):
    machine.begin_reconciliation()
    machine.record_exchange_status({"exchange_active": True, "trading_active": True})
    machine.reconciliation_complete({"status": "completed"})
    machine.enable_trading()


def test_required_happy_path_and_invalid_transition():
    machine = ExchangeLifecycle()
    assert machine.state == ExchangeLifecycleState.STARTING
    _active(machine)
    assert machine.state == ExchangeLifecycleState.TRADING
    assert [item.current for item in machine.history] == [
        "RECONCILING", "READY", "TRADING"
    ]
    with pytest.raises(InvalidLifecycleTransition):
        machine.begin_reconciliation()
    snapshot = machine.snapshot()
    assert snapshot["state"] == "TRADING"
    assert snapshot["recent_transitions"][-1]["reason"] == "entry_trading_enabled"


def test_status_maintenance_announcement_pause_and_reconcile_recovery():
    machine = ExchangeLifecycle()
    _active(machine)
    assert machine.record_exchange_status(
        {"exchange_active": True, "trading_active": False}
    )
    assert machine.state == ExchangeLifecycleState.PAUSED
    machine.record_exchange_status({"exchange_active": True, "trading_active": True})
    assert machine.state == ExchangeLifecycleState.RECONCILING
    machine.reconciliation_complete({"status": "completed"})
    machine.enable_trading()

    now = datetime.now(timezone.utc)
    machine.record_schedule({"schedule": {"maintenance_windows": [{
        "start_datetime": (now - timedelta(minutes=1)).isoformat(),
        "end_datetime": (now + timedelta(minutes=1)).isoformat(),
    }]}}, now)
    assert machine.state == ExchangeLifecycleState.PAUSED
    machine.record_announcements({"announcements": [{
        "type": "maintenance", "message": "Trading pause", "status": "active"
    }]})
    machine.record_schedule({"maintenance_windows": []}, now)
    assert machine.state == ExchangeLifecycleState.PAUSED
    machine.record_announcements({"announcements": []})
    assert machine.state == ExchangeLifecycleState.RECONCILING


def test_reconciliation_finishing_during_exchange_pause_stays_paused():
    machine = ExchangeLifecycle()
    machine.begin_reconciliation()
    machine.record_exchange_status({"exchange_active": False, "trading_active": False})
    machine.reconciliation_complete({"status": "completed"})
    assert machine.state == ExchangeLifecycleState.PAUSED
    assert machine.reason == "exchange_controls_paused"


@pytest.mark.parametrize("event,reason", [
    ("closed", "market_closed"),
    ("determined", "market_determined"),
    ("settled", "market_settled"),
])
def test_market_close_determination_and_settlement_enter_exit_only(event, reason):
    machine = ExchangeLifecycle()
    _active(machine)
    assert machine.record_market_event({
        "type": "market_lifecycle_v2",
        "msg": {"market_ticker": "KXTEST", "event_type": event},
    })
    assert machine.state == ExchangeLifecycleState.EXIT_ONLY
    assert machine.reason == reason


def test_early_close_feed_auth_and_divergence_are_hard_stops():
    now = datetime.now(timezone.utc)
    machine = ExchangeLifecycle()
    _active(machine)
    machine.record_market_event({"msg": {
        "market_ticker": "KXTEST", "event_type": "close_date_updated",
        "close_time": (now - timedelta(seconds=1)).isoformat(),
    }}, now)
    assert machine.reason == "market_early_close"
    assert machine.record_feed_state(True) is False
    assert machine.record_authentication_failure(1, 2) is False

    for trigger, expected in (
        (lambda item: item.record_feed_state(False), "exchange_feed_lost"),
        (lambda item: item.record_authentication_failure(2, 2), "authentication_failures"),
        (lambda item: item.reconciliation_complete({"status": "unsafe_divergence"}), "reconciliation_divergence"),
    ):
        other = ExchangeLifecycle()
        other.begin_reconciliation()
        trigger(other)
        assert other.state == ExchangeLifecycleState.EXIT_ONLY
        assert other.reason == expected


def test_deactivation_activation_and_shutdown_are_recorded():
    machine = ExchangeLifecycle()
    _active(machine)
    machine.record_market_event({"msg": {"ticker": "T", "type": "deactivated"}})
    assert machine.state == ExchangeLifecycleState.PAUSED
    machine.record_market_event({"msg": {"ticker": "T", "type": "activated"}})
    assert machine.state == ExchangeLifecycleState.RECONCILING
    assert machine.market_states["T"]["type"] == "activated"
    assert machine.shutdown()
    assert machine.shutdown() is False


def _supervisor(*, connected=True, trading_enabled=True):
    client = SimpleNamespace(
        connected=connected, auth_error_count=0,
        stream_ws=SimpleNamespace(websocket=object() if connected else None),
        on_api_error=Mock(), on_market_update=Mock(),
        subscribe_market_lifecycle=AsyncMock(),
        get_exchange_status=AsyncMock(return_value={
            "exchange_active": True, "trading_active": True
        }),
        get_exchange_schedule=AsyncMock(return_value={"maintenance_windows": []}),
        get_exchange_announcements=AsyncMock(return_value={"announcements": []}),
    )
    executor = SimpleNamespace(
        pause_entries=AsyncMock(), resume_entries=Mock(), block_new_entries=Mock(),
        on_reconciliation_alert=Mock(),
        run_continuous_reconciliation_once=AsyncMock(return_value={"status": "completed"}),
        _log_background_task_result=lambda task: task.exception(),
    )
    return ExchangeLifecycleSupervisor(
        client, executor, poll_interval_seconds=3600,
        auth_failure_threshold=2, trading_enabled=trading_enabled,
    ), client, executor


@pytest.mark.asyncio
async def test_supervisor_gates_startup_and_recovers_from_operator_pause():
    supervisor, client, executor = _supervisor()
    await supervisor.prepare()
    client.subscribe_market_lifecycle.assert_awaited_once()
    assert supervisor.machine.state == ExchangeLifecycleState.RECONCILING
    await supervisor.activate({"status": "completed"})
    assert supervisor.machine.state == ExchangeLifecycleState.TRADING
    executor.resume_entries.assert_called()
    await supervisor.operator_pause()
    assert supervisor.machine.state == ExchangeLifecycleState.PAUSED
    result = await supervisor.operator_resume()
    assert result["state"] == "TRADING"
    executor.run_continuous_reconciliation_once.assert_awaited_once()
    executor.operator_kill = AsyncMock(return_value={"mode": "exit_only"})
    killed = await supervisor.operator_kill()
    assert killed["exchange_lifecycle"]["state"] == "EXIT_ONLY"
    await supervisor.stop()
    assert supervisor.machine.state == ExchangeLifecycleState.SHUTTING_DOWN


@pytest.mark.asyncio
async def test_supervisor_callbacks_and_feed_loss_fail_closed():
    supervisor, client, executor = _supervisor(connected=False)
    supervisor.machine.begin_reconciliation()
    await supervisor.poll_once()
    assert supervisor.machine.state == ExchangeLifecycleState.EXIT_ONLY
    executor.block_new_entries.assert_called_with("exchange_feed_lost")

    second, second_client, second_executor = _supervisor()
    _active(second.machine)
    second_client.auth_error_count = 2
    second.on_api_error({"error": "401"})
    second_executor.block_new_entries.assert_called_with("authentication_failures")

    third, _, third_executor = _supervisor()
    _active(third.machine)
    third.on_reconciliation_divergence({"status": "unsafe_divergence"})
    third_executor.block_new_entries.assert_called_with("reconciliation_divergence")
    third.on_market_update({"type": "market_lifecycle_v2", "msg": {
        "ticker": "T", "event_type": "settled"
    }})


def test_supervisor_ignores_market_close_until_startup_reconciliation_finishes():
    supervisor, _, executor = _supervisor()
    supervisor.machine.begin_reconciliation()

    supervisor.on_market_update({
        "type": "market_lifecycle_v2",
        "msg": {"ticker": "OLD-MARKET", "event_type": "closed"},
    })

    assert supervisor.machine.state == ExchangeLifecycleState.RECONCILING
    assert supervisor.machine.market_states["OLD-MARKET"]["event_type"] == "closed"
    executor.block_new_entries.assert_not_called()


@pytest.mark.asyncio
async def test_ready_standby_does_not_enable_entries():
    supervisor, _, executor = _supervisor(trading_enabled=False)
    await supervisor.prepare()
    await supervisor.activate({"status": "standby_read_only"})
    assert supervisor.machine.state == ExchangeLifecycleState.READY
    executor.resume_entries.assert_not_called()
    await supervisor.stop()


@pytest.mark.asyncio
async def test_market_lifecycle_updates_portfolio_settlement_flags():
    supervisor, client, executor = _supervisor()
    position_manager = SimpleNamespace(mark_market_risk_state=AsyncMock())
    supervisor = ExchangeLifecycleSupervisor(
        client, executor, position_manager=position_manager
    )
    supervisor.on_market_update({
        "type": "market_lifecycle_v2",
        "msg": {"ticker": "GAME", "event_type": "closed"},
    })
    await asyncio.sleep(0)
    position_manager.mark_market_risk_state.assert_awaited_with(
        "GAME", settlement_pending=True, unresolved=False
    )

    supervisor.on_market_update({
        "msg": {"ticker": "GAME", "event_type": "inactive"},
    })
    await asyncio.sleep(0)
    position_manager.mark_market_risk_state.assert_awaited_with(
        "GAME", unresolved=True
    )


@pytest.mark.asyncio
async def test_unrelated_market_close_does_not_stop_account_trading():
    supervisor, client, executor = _supervisor()
    position_manager = SimpleNamespace(
        mark_market_risk_state=AsyncMock(),
        get_position=AsyncMock(return_value=None),
        get_pending_orders=AsyncMock(return_value=[]),
    )
    supervisor = ExchangeLifecycleSupervisor(
        client, executor, position_manager=position_manager
    )
    _active(supervisor.machine)
    supervisor._startup_reconciled = True

    supervisor.on_market_update({
        "type": "market_lifecycle_v2",
        "msg": {"ticker": "UNRELATED", "event_type": "closed"},
    })
    await asyncio.sleep(0)

    assert supervisor.machine.state == ExchangeLifecycleState.TRADING
    executor.block_new_entries.assert_not_called()
