"""Regression coverage for fixed-point holdings and fail-closed startup."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.strategy.executor import TradeExecutor
from tests.ledger_stub import LedgerStub
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.position_manager import PositionManager
from tests.factories import make_executor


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


@pytest.mark.parametrize(('quantity', 'side'), [('10.00', 'yes'), ('-10.00', 'no')])
def test_fixed_point_signed_position_preserves_contract_cost(quantity, side):
    position = TradeExecutor._extract_exchange_position(_position(position_fp=quantity))

    assert position['side'] == side
    assert position['size'] == 10
    assert position['entry_price'] == 50.5


@pytest.mark.parametrize('row', [
    _position(position_fp='0.00', market_exposure_dollars='0.0000'),
])
def test_verified_flat_rows_are_skipped(row):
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
def test_unmanageable_exposure_raises_instead_of_disappearing(changes, error):
    with pytest.raises(RuntimeError, match=error):
        TradeExecutor._extract_exchange_position(_position(**changes))


@pytest.mark.parametrize('row', [
    {'ticker': 'TEST', 'market_exposure_dollars': '5.00'},
    {'ticker': 'TEST', 'position_fp': '10.00'},
])
def test_missing_quantity_cost_or_ambiguous_side_fails_closed(row):
    with pytest.raises(RuntimeError, match='Cannot reconcile'):
        TradeExecutor._extract_exchange_position(row)


@pytest.mark.asyncio
async def test_recovery_keeps_exchange_visibility_but_only_monitors_yes_exits():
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
async def test_failed_startup_discards_non_durable_cache_and_does_not_start_workers(response):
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
async def test_clean_startup_reconciliation_lets_lifecycle_become_ready(submissions_enabled):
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
