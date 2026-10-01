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


def test_status_and_maintenance_pause_and_reconcile_recovery():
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
    machine.record_schedule({"maintenance_windows": []}, now)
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
    ("finalized", "market_finalized"),
])
def test_market_close_and_settlement_block_only_that_market(event, reason):
    """The lifecycle feed covers every Kalshi market; one closing is routine."""
    machine = ExchangeLifecycle()
    _active(machine)
    assert machine.record_market_event({
        "type": "market_lifecycle_v2",
        "msg": {"market_ticker": "KXTEST", "event_type": event},
    }) == "KXTEST"
    assert machine.state == ExchangeLifecycleState.TRADING
    assert machine.blocked_markets == {"KXTEST": reason}
    # Repeats change nothing, and reactivation never lifts a settlement.
    assert machine.record_market_event({"msg": {"market_ticker": "KXTEST", "event_type": event}}) is None
    assert machine.record_market_event({"msg": {"market_ticker": "KXTEST", "event_type": "activated"}}) is None
    assert machine.blocked_markets == {"KXTEST": reason}
    assert machine.snapshot()["blocked_markets"] == {"KXTEST": reason}


def test_early_close_blocks_the_market_and_future_close_dates_do_not():
    now = datetime.now(timezone.utc)
    machine = ExchangeLifecycle()
    _active(machine)
    assert machine.record_market_event({"msg": {
        "market_ticker": "LATER", "event_type": "close_date_updated",
        "close_time": (now + timedelta(hours=1)).isoformat(),
    }}, now) is None
    assert machine.record_market_event({"msg": {
        "market_ticker": "KXTEST", "event_type": "close_date_updated",
        "close_time": (now - timedelta(seconds=1)).replace(tzinfo=None).isoformat(),
    }}, now.replace(tzinfo=None)) == "KXTEST"
    assert machine.blocked_markets == {"KXTEST": "market_early_close"}
    assert machine.state == ExchangeLifecycleState.TRADING
    assert machine.record_market_event({"msg": {"event_type": "settled"}}) is None


def test_feed_auth_and_divergence_are_hard_stops():
    machine = ExchangeLifecycle()
    _active(machine)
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
    assert machine.record_market_event({"msg": {"ticker": "T", "type": "deactivated"}}) == "T"
    assert machine.state == ExchangeLifecycleState.TRADING
    assert machine.blocked_markets == {"T": "market_deactivated"}
    assert machine.record_market_event({"msg": {"ticker": "T", "type": "activated"}}) == "T"
    assert machine.blocked_markets == {}
    assert machine.state == ExchangeLifecycleState.TRADING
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


def test_supervisor_routes_market_events_to_per_market_blocks():
    supervisor, _, executor = _supervisor()
    executor.block_market = Mock()
    executor.unblock_market = Mock()
    _active(supervisor.machine)
    supervisor.machine.enable_trading()

    supervisor.on_market_update({"type": "market_lifecycle_v2", "msg": {
        "ticker": "OTHER-GAME", "event_type": "settled"
    }})
    executor.block_market.assert_called_once_with("OTHER-GAME", "market_settled")
    executor.block_new_entries.assert_not_called()
    assert supervisor.machine.state == ExchangeLifecycleState.TRADING

    supervisor.on_market_update({"msg": {"ticker": "T", "event_type": "deactivated"}})
    supervisor.on_market_update({"msg": {"ticker": "T", "event_type": "activated"}})
    executor.unblock_market.assert_called_once_with("T")

    # An executor without per-market support is left untouched.
    del executor.block_market
    supervisor.on_market_update({"msg": {"ticker": "NEW", "event_type": "closed"}})
    del executor.unblock_market
    supervisor.on_market_update({"msg": {"ticker": "T2", "event_type": "inactive"}})
    supervisor.on_market_update({"msg": {"ticker": "T2", "event_type": "active"}})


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
