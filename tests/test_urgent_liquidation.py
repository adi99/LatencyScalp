"""Durable liquidation intent, bounded sweeps, and entry fencing."""
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.dashboard.exposure import exit_evidence
from src.storage.ledger import TransactionalLedger
from src.strategy.position_manager import PositionManager
from src.strategy.urgent_exit import bounded_bid_plan
from tests.factories import make_executor
from tests.strategy.exit_monitor.exit_orders_helpers import setup


@pytest.mark.asyncio
async def test_stop_stays_required_after_price_recovery():
    monitor, position, book, _ = setup(size=100, depth=30)
    first = await monitor._check_exit_conditions(position)
    assert first.reason == 'stop_loss' and first.exit_size == 30
    book.bid, book.ask = 51, 53
    recovered = await monitor._check_exit_conditions(position)
    assert recovered.should_exit and recovered.reason == 'stop_loss'
    assert position['urgent_exit']['remaining'] == 100  # submission is not a fill


@pytest.mark.asyncio
async def test_missing_bid_latches_stop_before_liquidity_returns():
    monitor, position, book, _ = setup()
    book.bid = None
    condition = await monitor._check_exit_conditions(position)
    assert not condition.should_exit
    assert position['urgent_exit']['reason'] == 'stop_loss'
    status = monitor.urgent_exit_status(position)
    assert status['remaining'] == position['size'] and status['blocked_reason']
    book.bid, book.ask = 51, 53
    assert (await monitor._check_exit_conditions(position)).reason == 'stop_loss'


def snapshot_book(levels):
    return SimpleNamespace(get_orderbook_snapshot=lambda _: {'yes': levels, 'no': [
        {'type': 'bid', 'price': 49, 'size': 10000}]})


def test_sweep_uses_only_bids_on_held_contract_and_respects_price_floor():
    book = snapshot_book([
        {'type': 'bid', 'price': 47, 'size': 1000},
        {'type': 'ask', 'price': 49, 'size': 1000},
        {'type': 'bid', 'price': 50, 'size': 30},
        {'type': 'bid', 'price': 48, 'size': 70},
    ])
    assert bounded_bid_plan(book, 'TEST', 'yes', 50, 100, 2) == (48, 100)
    assert bounded_bid_plan(book, 'TEST', 'yes', 50, 100, 1) == (50, 30)
    assert bounded_bid_plan(book, 'TEST', 'yes', 50, 20, 2) == (50, 20)


@pytest.mark.asyncio
async def test_urgent_submission_sweeps_and_rechecks_changed_depth():
    monitor, position, book, _ = setup(size=100, depth=30)
    monitor.config.URGENT_EXIT_MAX_SLIPPAGE_CENTS = 2
    levels = [{'type': 'bid', 'price': 43, 'size': 30},
              {'type': 'bid', 'price': 41, 'size': 70}]
    book.get_orderbook_snapshot = lambda _: {'yes': levels}
    condition = await monitor._check_exit_conditions(position)
    assert (condition.exit_price, condition.exit_size) == (41, 100)
    levels[1]['size'] = 20
    await monitor._execute_exit(position, condition)
    order = monitor.executor.execute_trade.await_args.kwargs
    assert (order['price'], order['size']) == (41, 50)


async def open_manager(size=100):
    manager = PositionManager(1000, 1000, max_urgent_exit_exposure=20)
    await manager.add_position('TEST', 'yes', size, 50, .2)
    return manager


@pytest.mark.asyncio
async def test_confirmed_partial_fills_reduce_requirement_and_release_entry_blocks():
    manager = await open_manager()
    manager.require_urgent_exit('TEST', 'yes', 'stop_loss', 100)
    assert await manager.urgent_entry_block_reason('TEST') == 'urgent_exit_in_progress'
    assert await manager.urgent_entry_block_reason('OTHER') == 'urgent_exit_exposure_limit'
    assert await manager.reserve_pending_order(client_order_id='buy', ticker='TEST', side='yes',
        action='buy', size=1, price=50, edge=.2) == 0
    await manager.close_position('TEST', 43, 70, 'yes')
    position = await manager.get_position('TEST', 'yes')
    assert position['urgent_exit']['remaining'] == 30
    assert await manager.urgent_entry_block_reason('OTHER') is None  # $15 remains
    assert await manager.urgent_entry_block_reason('TEST') == 'urgent_exit_in_progress'
    await manager.close_position('TEST', 43, 30, 'yes')
    assert await manager.urgent_entry_block_reason('TEST') is None


@pytest.mark.asyncio
async def test_timeout_only_requires_expired_lots_and_does_not_exit_newer_lots():
    manager = await open_manager(10)
    manager.positions['TEST:yes']['lots'][0]['entry_time'] -= timedelta(seconds=120)
    manager.positions['TEST:yes']['entry_time'] -= timedelta(seconds=120)
    await manager.add_position('TEST', 'yes', 5, 50, .2)
    monitor, _, book, _ = setup(reason='timeout', size=15, depth=100)
    monitor.position_manager = manager
    position = await manager.get_position('TEST', 'yes')
    result = await monitor._check_exit_conditions(position)
    assert result.reason == 'timeout' and result.exit_size == 10
    await manager.close_position('TEST', 49, 10, 'yes')
    remaining = await manager.get_position('TEST', 'yes')
    assert remaining['size'] == 5 and remaining['urgent_exit'] is None
    assert (await monitor._check_exit_conditions(remaining)).reason != 'timeout'


@pytest.mark.asyncio
async def test_intent_and_partial_remainder_survive_real_sqlite_restart(tmp_path):
    url = f"sqlite+aiosqlite:///{(tmp_path / 'urgent.db').as_posix()}"
    ledger = TransactionalLedger(url)
    await ledger.initialize()
    try:
        manager = await open_manager()
        executor = make_executor(position_manager=manager, ledger=ledger)
        await executor.persist_exit_requirement('TEST', 'yes', 'stop_loss', 100)
        await manager.close_position('TEST', 43, 30, 'yes')
        await executor._persist_runtime_state([])
        await ledger.close()
        ledger = TransactionalLedger(url)
        await ledger.initialize()
        saved = await ledger.load_runtime_state()
        restarted = PositionManager(1000, 1000)
        await restarted.replace_positions(saved['positions'])
        position = await restarted.get_position('TEST', 'yes')
        assert position['urgent_exit']['remaining'] == 70
        monitor, _, book, _ = setup(size=70, depth=100)
        monitor.position_manager = restarted
        monitor.register_reconciled_position(position)
        book.bid, book.ask = 51, 53
        assert (await monitor._check_exit_conditions(position)).reason == 'stop_loss'
    finally:
        await ledger.close()


@pytest.mark.asyncio
async def test_failed_persistence_prevents_sell_and_retries_dirty_requirement():
    manager = await open_manager()
    executor = make_executor(position_manager=manager)
    executor.ledger.sync_runtime_state = AsyncMock(side_effect=[RuntimeError('disk'), None])
    executor.execute_trade = AsyncMock()
    monitor, _, _, _ = setup(size=100)
    monitor.position_manager, monitor.executor = manager, executor
    condition = await monitor._check_exit_conditions(await manager.get_position('TEST', 'yes'))
    assert condition.reason == 'exit_state_persistence_failed' and not condition.should_exit
    assert await manager.urgent_entry_block_reason('TEST')
    executor.execute_trade.assert_not_awaited()
    condition = await monitor._check_exit_conditions(await manager.get_position('TEST', 'yes'))
    assert condition.should_exit and condition.reason == 'stop_loss'
    assert executor.ledger.sync_runtime_state.await_count == 2


@pytest.mark.asyncio
async def test_dust_remains_required_and_visible_until_resolution():
    monitor, position, book, index = setup(size=3)
    position['ticker'] = 'PM-test'
    position['urgent_exit'] = {'reason': 'stop_loss', 'remaining': 3, 'started_at': time.time() - 20}
    index.get_market_metadata = lambda _: {'min_order_size': 5}
    # This test is about the venue minimum, independent of book guard details.
    monitor._validate_emergency_exit_orderbook = lambda _: SimpleNamespace(ok=True, best_bid=43, best_ask=45)
    monitor._stop_breach_without_executable_bid = lambda *_: None
    monitor.register_reconciled_position(position)
    result = await monitor._check_exit_conditions(position)
    assert not result.should_exit and result.reason == 'below_market_minimum'
    evidence = exit_evidence(monitor, position, [])
    assert evidence['urgent_exit_status']['remaining'] == 3
    assert evidence['urgent_exit_status']['held_to_resolution'] is True
    assert evidence['urgent_exit_status']['duration_seconds'] >= 20


@pytest.mark.asyncio
async def test_confirmed_fill_commits_required_remainder_and_rollback_keeps_intent():
    from tests.storage.ledger_helpers import setup as fill_setup, fill_order
    executor, monitor, _ = await fill_setup()
    try:
        await fill_order(executor, monitor, 'entry', 'buy', 10)
        await executor.persist_exit_requirement('TEST', 'yes', 'stop_loss', 10)
        commit = executor.ledger.commit_fill
        executor.ledger.commit_fill = AsyncMock(side_effect=RuntimeError('disk'))
        with pytest.raises(RuntimeError):
            await fill_order(executor, monitor, 'failed-sell', 'sell', 3)
        position = await executor.position_manager.get_position('TEST', 'yes')
        assert position['size'] == position['urgent_exit']['remaining'] == 10
        executor.ledger.commit_fill = commit
        await fill_order(executor, monitor, 'sell', 'sell', 3)
        saved = await executor.ledger.load_runtime_state()
        assert saved['positions'][0]['size'] == saved['positions'][0]['urgent_exit']['remaining'] == 7
    finally:
        await executor.ledger.close()


@pytest.mark.asyncio
async def test_delayed_timeout_requirement_does_not_reliquidate_new_lots():
    manager = await open_manager(10)
    manager.positions['TEST:yes']['lots'][0]['entry_time'] -= timedelta(seconds=120)
    await manager.add_position('TEST', 'yes', 5, 50, .2)
    executor = make_executor(position_manager=manager)
    # The old lot closes before a monitor's stale timeout request gets the fill lock.
    await manager.close_position('TEST', 49, 10, 'yes')
    assert await executor.persist_exit_requirement('TEST', 'yes', 'timeout', 10, timeout_seconds=60) is None
    assert (await manager.get_position('TEST', 'yes'))['size'] == 5


@pytest.mark.asyncio
async def test_queued_entry_is_rejected_after_urgent_exit_appears():
    from tests.main.orchestration_helpers import _bot
    bot = _bot()
    manager = await open_manager()
    bot.position_manager = manager
    manager.require_urgent_exit('TEST', 'yes', 'stop_loss', 100)
    assert await bot._validate_queued_entry({'ticker': 'TEST', 'side': 'yes'}) == 'urgent_exit_in_progress'
    assert await bot._validate_queued_entry({'ticker': 'OTHER', 'side': 'yes'}) == 'urgent_exit_exposure_limit'


def test_entry_buffer_accounts_for_existing_holdings_and_pending_buys(monkeypatch):
    from tests.main.orchestration_helpers import _bot
    from tests.main.entry_sizing_helpers import _book
    from config import Config
    bot = _bot()
    monkeypatch.setattr(Config, 'MAX_ENTRY_TO_BID_DEPTH_RATIO', .5)
    bot.position_manager.positions = {'TEST:yes': {'ticker': 'TEST', 'side': 'yes', 'size': 40}}
    bot.position_manager.pending_orders = {'buy': {'client_order_id': 'buy', 'ticker': 'TEST',
        'side': 'yes', 'action': 'buy', 'size': 20}}
    _book(bot, ask_depth=200, bid_depth=200)
    assert bot._cap_size_to_liquidity('TEST', 'yes', 45, 100)[0] == 40
    assert bot._cap_size_to_liquidity('TEST', 'yes', 45, 100, exclude_client_order_id='buy')[0] == 60


@pytest.mark.asyncio
async def test_unresolved_exit_raises_alert_and_reports_global_entry_block():
    from tests.main.orchestration_helpers import _bot
    bot = _bot()
    manager = await open_manager()
    manager.require_urgent_exit('TEST', 'yes', 'stop_loss', 100)
    manager.positions['TEST:yes']['urgent_exit']['started_at'] = time.time() - 30
    monitor, _, _, _ = setup(size=100)
    bot.position_manager, bot.exit_monitor = manager, monitor
    monitor.position_manager = manager
    status = await bot._control_plane_status()
    assert {'urgent_exit_unresolved', 'urgent_exit_exposure_limit'} <= {a['code'] for a in status['alerts']}
    assert 'urgent_exit_exposure_limit' in status['not_ready_reasons']
    assert status['risk']['urgent_exit_exposure_dollars'] == 50
    assert status['position_controls']['TEST:yes']['urgent_exit_status']['remaining'] == 100


@pytest.mark.asyncio
async def test_expired_slice_below_minimum_waits_instead_of_selling_younger_lots():
    monitor, position, book, index = setup(reason='timeout', size=8)
    position['ticker'] = 'PM-test'
    position['lots'] = [
        {'size': 3, 'entry_time': datetime.now(timezone.utc) - timedelta(seconds=120)},
        {'size': 5, 'entry_time': datetime.now(timezone.utc)},
    ]
    index.get_market_metadata = lambda _: {'min_order_size': 5}
    monitor._validate_emergency_exit_orderbook = lambda _: SimpleNamespace(ok=True, best_bid=49, best_ask=51)
    monitor._stop_breach_without_executable_bid = lambda *_: None
    monitor.register_reconciled_position(position)
    result = await monitor._check_exit_conditions(position)
    assert not result.should_exit and result.reason == 'required_quantity_below_minimum'
    assert position['urgent_exit']['remaining'] == 3
    assert not monitor.urgent_exit_status(position)['held_to_resolution']


@pytest.mark.parametrize('name,value', [
    ('URGENT_EXIT_MAX_SLIPPAGE_CENTS', -1), ('URGENT_EXIT_MAX_SLIPPAGE_CENTS', float('nan')),
    ('MAX_URGENT_EXIT_EXPOSURE', 0), ('MAX_URGENT_EXIT_EXPOSURE', float('inf')),
    ('URGENT_EXIT_ALERT_SECONDS', 0), ('URGENT_EXIT_ALERT_SECONDS', float('nan')),
])
def test_invalid_liquidation_config_is_rejected(name, value):
    from config import Config
    errors = type('InvalidConfig', (Config,), {name: value}).validate()
    assert any(name in error for error in errors)
