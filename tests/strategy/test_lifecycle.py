"""Exchange lifecycle and position recovery."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.strategy.executor import TradeExecutor
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.lifecycle import (
    ExchangeLifecycle,
    ExchangeLifecycleState,
    ExchangeLifecycleSupervisor,
    InvalidLifecycleTransition,
)
from src.strategy.position_manager import PositionManager
from src.utils.health_check import ControlPlaneServer
from tests.factories import make_executor
from tests.ledger_stub import LedgerStub


def _active(machine):
    machine.begin_reconciliation()
    machine.record_exchange_status({"exchange_active": True, "trading_active": True})
    machine.reconciliation_complete({"status": "completed"})
    machine.enable_trading()


def _supervisor(*, connected=True, trading_enabled=True, paper_books_ready=None):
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
        paper_books_ready=paper_books_ready,
    ), client, executor


class TestExchangeLifecycle:
    def test_required_happy_path_and_invalid_transition(self):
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

    def test_status_and_maintenance_pause_and_reconcile_recovery(self):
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

    def test_reconciliation_finishing_during_exchange_pause_stays_paused(self):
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
    def test_market_close_and_settlement_block_only_that_market(self, event, reason):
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

    def test_early_close_blocks_the_market_and_future_close_dates_do_not(self):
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

    def test_feed_auth_and_divergence_are_hard_stops(self):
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

    def test_deactivation_activation_and_shutdown_are_recorded(self):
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

    @pytest.mark.asyncio
    async def test_supervisor_gates_startup_and_recovers_from_operator_pause(self):
        supervisor, client, executor = _supervisor()
        await supervisor.prepare()
        client.subscribe_market_lifecycle.assert_awaited_once()
        assert supervisor.machine.state == ExchangeLifecycleState.RECONCILING
        await supervisor.activate({"status": "completed"})
        assert supervisor.machine.state == ExchangeLifecycleState.TRADING
        executor.resume_entries.assert_called()
        await supervisor.operator_pause()
        assert supervisor.machine.state == ExchangeLifecycleState.PAUSED
        observed_at = datetime.now(timezone.utc)
        executor.run_continuous_reconciliation_once.return_value = {
            "status": "completed", "timestamp": observed_at,
        }
        control = ControlPlaneServer(
            status_provider=supervisor.snapshot, pause_handler=supervisor.operator_pause,
            resume_handler=supervisor.operator_resume, kill_handler=supervisor.operator_kill,
            auth_token="test-control-token",
        )
        async with TestClient(TestServer(control.app)) as client:
            response = await client.post("/resume", headers={"Authorization": "Bearer test-control-token"})
            assert response.status == 200
            result = await response.json()
        assert result["state"] == "TRADING"
        assert result["recent_transitions"][-2]["details"]["summary"]["timestamp"] == observed_at.isoformat()
        executor.run_continuous_reconciliation_once.assert_awaited_once()
        executor.operator_kill = AsyncMock(return_value={"mode": "exit_only"})
        killed = await supervisor.operator_kill()
        assert killed["exchange_lifecycle"]["state"] == "EXIT_ONLY"
        await supervisor.stop()
        assert supervisor.machine.state == ExchangeLifecycleState.SHUTTING_DOWN

    @pytest.mark.asyncio
    @pytest.mark.parametrize("operator_paused", [False, True])
    async def test_paper_feed_recovery_waits_for_fresh_books(self, operator_paused):
        books_ready = Mock(return_value=False)
        supervisor, client, executor = _supervisor(paper_books_ready=books_ready)
        await supervisor.prepare()
        await supervisor.activate({"status": "completed"})
        try:
            if operator_paused:
                await supervisor.operator_pause()
            executor.resume_entries.reset_mock()
            client.stream_ws.websocket = None
            await supervisor.poll_once()
            assert supervisor.machine.state == ExchangeLifecycleState.PAUSED
            assert "exchange_feed_lost" in supervisor.machine.pause_reasons
            executor.block_new_entries.assert_not_called()

            client.stream_ws.websocket = object()
            await supervisor.poll_once()
            assert supervisor.machine.state == ExchangeLifecycleState.PAUSED
            executor.run_continuous_reconciliation_once.assert_not_awaited()
            executor.resume_entries.assert_not_called()

            books_ready.return_value = True
            await supervisor.poll_once()
            assert "exchange_feed_lost" not in supervisor.machine.pause_reasons
            if operator_paused:
                assert supervisor.machine.state == ExchangeLifecycleState.PAUSED
                executor.resume_entries.assert_not_called()
                await supervisor.operator_resume()
            assert supervisor.machine.state == ExchangeLifecycleState.TRADING
            executor.run_continuous_reconciliation_once.assert_awaited_once()
            executor.resume_entries.assert_called_once()
        finally:
            await supervisor.stop()

    @pytest.mark.asyncio
    async def test_supervisor_callbacks_and_feed_loss_fail_closed(self):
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

    def test_supervisor_routes_market_events_to_per_market_blocks(self):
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
    async def test_ready_standby_does_not_enable_entries(self):
        supervisor, _, executor = _supervisor(trading_enabled=False)
        await supervisor.prepare()
        await supervisor.activate({"status": "standby_read_only"})
        assert supervisor.machine.state == ExchangeLifecycleState.READY
        executor.resume_entries.assert_not_called()
        await supervisor.stop()

    @pytest.mark.asyncio
    async def test_market_lifecycle_updates_portfolio_settlement_flags(self):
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


def _position(**changes):
    row = {
        'ticker': 'TEST-MARKET',
        'position_fp': '10.00',
        'market_exposure_dollars': '5.0500',
    }
    row.update(changes)
    return row


def _executor(response):
    executor = make_executor()
    executor.ledger = LedgerStub()
    executor._fill_effect_states = {}
    executor.kalshi_client = SimpleNamespace(
        get_positions=AsyncMock(return_value=response),
        get_orders=AsyncMock(return_value={'orders': []}),
        get_fills=AsyncMock(return_value={'fills': []}),
        get_balance=AsyncMock(return_value={'balance': 10000}),
    )
    executor.position_manager = PositionManager(1000, 300)
    executor.submissions_enabled = True
    executor.running = False
    executor.pending_lock = asyncio.Lock()
    executor.pending_client_order_ids = {}
    executor.trade_metadata = {}
    executor.order_metadata_by_order_id = {}
    executor.unmatched_fills_by_order_id = {}
    executor.unmatched_fill_ids = set()
    executor.processed_fill_ids = set()
    executor._trade_metadata_max_size = 10000
    executor.account_balance = None
    executor.last_reconciliation = {}
    executor.order_worker_task = None
    executor.cleanup_task = None
    return executor


class TestPositionRecoverySchema:
    """Regression coverage for fixed-point holdings and fail-closed startup."""

    @pytest.mark.parametrize(('quantity', 'side'), [('10.00', 'yes'), ('-10.00', 'no')])
    def test_fixed_point_signed_position_preserves_contract_cost(self, quantity, side):
        position = TradeExecutor._extract_exchange_position(_position(position_fp=quantity))

        assert position['side'] == side
        assert position['size'] == 10
        assert position['entry_price'] == 50.5

    @pytest.mark.parametrize('row', [
        _position(position_fp='0.00', market_exposure_dollars='0.0000'),
    ])
    def test_verified_flat_rows_are_skipped(self, row):
        assert TradeExecutor._extract_exchange_position(row) is None

    @pytest.mark.parametrize(('changes', 'error'), [
        ({'position_fp': '0.50'}, 'entry price'),
        ({'position_fp': '-2.50'}, 'entry price'),
        ({'position_fp': 'NaN'}, 'non-finite'),
        ({'position_fp': 'Infinity'}, 'non-finite'),
        ({'position_fp': 'oops'}, 'invalid position_fp'),
        ({'position_fp': None}, 'invalid position_fp'),
        ({'position': 9}, 'unsupported legacy'),
        ({'ticker': ''}, 'missing ticker'),
        ({'market_exposure_dollars': 'NaN'}, 'non-finite'),
        ({'market_exposure_dollars': '-5.00'}, 'negative exposure'),
        ({'market_exposure_dollars': None}, 'invalid market_exposure_dollars'),
        ({'market_exposure_dollars': '0.00'}, 'entry price'),
        ({'market_exposure_dollars': '10.01'}, 'entry price'),
        ({'position_fp': '0.00'}, 'flat quantity with nonzero exposure'),
    ])
    def test_unmanageable_exposure_raises_instead_of_disappearing(self, changes, error):
        with pytest.raises(RuntimeError, match=error):
            TradeExecutor._extract_exchange_position(_position(**changes))

    @pytest.mark.parametrize('row', [
        {'ticker': 'TEST', 'market_exposure_dollars': '5.00'},
        {'ticker': 'TEST', 'position_fp': '10.00'},
    ])
    def test_missing_quantity_cost_or_ambiguous_side_fails_closed(self, row):
        with pytest.raises(RuntimeError, match='Cannot reconcile'):
            TradeExecutor._extract_exchange_position(row)

    @pytest.mark.asyncio
    async def test_recovery_keeps_exchange_visibility_but_only_monitors_yes_exits(self):
        executor = _executor({'positions': [
            _position(ticker='YES-MARKET'),
            _position(ticker='NO-MARKET', position_fp='-10.00', market_exposure_dollars='3.0500'),
            _position(ticker='FLAT', position_fp='0.00', market_exposure_dollars='0.00'),
        ]})
        response = await executor.kalshi_client.get_positions()
        await executor.position_manager.replace_positions(
            executor._normalize_exchange_positions(response)
        )

        summary = await executor.reconcile_state()
        positions = await executor.position_manager.get_all_positions()
        monitor = PositionExitMonitor(executor.position_manager, None, executor, None)
        restored = monitor.register_reconciled_state(positions)

        assert summary['positions'] == 2
        assert restored['positions'] == 1
        assert set(monitor.position_targets) == {'YES-MARKET:yes'}
        assert positions[0]['entry_price'] == 50.5
        assert positions[1]['entry_price'] == 30.5
        assert executor.position_manager._total_exposure_unlocked() == pytest.approx(8.10)

    @pytest.mark.parametrize('response', [
        None,
        {},
        {'positions': None},
        {'positions': [None]},
        {'positions': [_position(), _position()]},
        {'positions': [_position(), _position(ticker='BAD', position_fp='0.50')]},
    ])
    @pytest.mark.asyncio
    async def test_failed_startup_discards_non_durable_cache_and_does_not_start_workers(self, response):
        executor = _executor(response)
        await executor.position_manager.add_position('EXISTING', 'yes', 2, 50, .05)
        executor.pending_client_order_ids['existing-order'] = (0, 0)
        executor.trade_metadata['existing-order'] = {'order_id': 'existing-exchange-order'}
        original_positions = await executor.position_manager.get_all_positions()

        with pytest.raises(RuntimeError, match='Cannot reconcile'):
            await executor.start()

        assert original_positions
        assert await executor.position_manager.get_all_positions() == []
        assert executor.pending_client_order_ids == {}
        assert executor.trade_metadata == {}
        assert not executor.running
        assert executor.order_worker_task is None
        assert executor.cleanup_task is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('submissions_enabled', [True, False])
    async def test_clean_startup_reconciliation_lets_lifecycle_become_ready(self, submissions_enabled):
        """A clean summary must not be read as a divergence (exit-only startup)."""
        from src.strategy.lifecycle import ExchangeLifecycle, ExchangeLifecycleState

        executor = _executor({'positions': []})
        executor.submissions_enabled = submissions_enabled
        summary = await executor.reconcile_state()

        machine = ExchangeLifecycle()
        machine.begin_reconciliation()
        machine.record_exchange_status({"exchange_active": True, "trading_active": True})
        machine.reconciliation_complete(summary)
        assert summary['status'] == 'completed'
        assert machine.state == ExchangeLifecycleState.READY
