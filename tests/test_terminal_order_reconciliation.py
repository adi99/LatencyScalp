"""Out-of-order terminal messages must not erase fills or release uncertain risk."""

import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.strategy.executor import TradeExecutor
from tests.ledger_stub import LedgerStub
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.position_manager import PositionManager
from tests.factories import make_executor


async def _executor(action='buy', side='yes'):
    e = make_executor()
    e.ledger = LedgerStub()
    e._fill_effect_states = {}
    e.position_manager = PositionManager(1000, 300)
    e.kalshi_client = SimpleNamespace()
    e.pending_lock = asyncio.Lock()
    e.pending_client_order_ids = {'client-1': (time.time(), 0)}
    e.trade_metadata = {}
    e.order_metadata_by_order_id = {}
    e.unmatched_fills_by_order_id = {}
    e.unmatched_fill_ids = set()
    e.processed_fill_ids = set()
    e._trade_metadata_max_size = 10000
    e.fill_mismatch_count = 0
    e.fill_mismatch_callbacks = []
    e.metrics_tracker = SimpleNamespace(
        open_trades={}, record_trade_entry=AsyncMock(),
        record_partial_exit=AsyncMock(), record_trade_exit=AsyncMock(),
    )
    monitor = PositionExitMonitor(e.position_manager, None, e, None)
    if action == 'sell':
        await e.position_manager.add_position('TEST', side, 10, 50, .2)
        monitor.register_position('TEST', side, 50, 65, 'old-entry')
        monitor.pending_exit_orders[f'TEST:{side}'] = ('client-1', time.time())
    await e.position_manager.reserve_pending_order(
        client_order_id='client-1', ticker='TEST', side=side,
        action=action, size=10, price=50, edge=.2,
    )
    metadata = dict(
        client_order_id='client-1', order_id='exchange-1', ticker='TEST',
        side=side, action=action, price=50, quantity=10, edge=.2,
        pinnacle_price=.65, kalshi_price=.5, filled_size=0, fees_paid=0.,
        exit_monitor=monitor, close_reason='timeout' if action == 'sell' else None,
    )
    e._store_order_metadata('client-1', metadata)
    e.order_metadata_by_order_id['exchange-1'] = metadata
    return e, monitor, metadata


def _fill(metadata, trade_id='fill-1', size=5):
    outcome, book = TradeExecutor._expected_canonical_direction(metadata['side'], metadata['action'])
    return dict(
        trade_id=trade_id, order_id='exchange-1', market_ticker='TEST',
        outcome_side=outcome, book_side=book, count_fp=f'{size}.00',
        **{f"{metadata['side']}_price_dollars": '0.5000'},
        is_taker=True, fee_cost='0.00',
    )


async def _terminal(e, status='canceled', **extra):
    e._handle_order_update({'msg': dict(
        order_id='exchange-1', client_order_id='client-1', status=status, **extra,
    )})
    await asyncio.sleep(0)
    await asyncio.sleep(0)


@pytest.mark.parametrize('status', ['canceled', 'cancelled', 'expired', 'rejected', 'executed'])
@pytest.mark.parametrize('side', ['yes', 'no'])
@pytest.mark.asyncio
async def test_terminal_before_fill_retains_identity_and_exposure(status, side):
    e, monitor, metadata = await _executor(side=side)
    await _terminal(e, status, fill_count_fp='5.00')
    assert e.order_metadata_by_order_id['exchange-1'] is metadata
    assert e.position_manager._total_exposure_unlocked() == 5.0
    assert await e.position_manager.get_all_positions() == []

    fill = _fill(metadata)
    await e.handle_fill_update(fill)
    await e.handle_fill_update(fill)  # WebSocket replay must remain idempotent.
    position = await e.position_manager.get_position('TEST', side)
    assert position['size'] == 5
    assert (f'TEST:{side}' in monitor.position_targets) == (side == 'yes')
    assert await e.position_manager.get_pending_orders() == []
    assert e.unmatched_fills_by_order_id == {}
    assert metadata['terminal_reconciled']
    assert len(e.position_manager.trades) == 1


@pytest.mark.parametrize('side', ['yes'])
@pytest.mark.asyncio
async def test_late_sell_fills_block_replacement_exit_until_all_are_applied(side):
    e, monitor, metadata = await _executor('sell', side)
    await _terminal(e, fill_count_fp='5.00')
    assert f'TEST:{side}' in monitor.pending_exit_orders
    assert await e.position_manager.reserve_pending_order(
        client_order_id='replacement', ticker='TEST', side=side,
        action='sell', size=10, price=50, edge=0,
    ) == 0
    await e.handle_fill_update(_fill(metadata, size=2))
    assert f'TEST:{side}' in monitor.pending_exit_orders
    await e.handle_fill_update(_fill(metadata, trade_id='fill-2', size=3))
    assert (await e.position_manager.get_position('TEST', side))['size'] == 5
    assert f'TEST:{side}' not in monitor.pending_exit_orders
    assert await e.position_manager.get_pending_orders() == []
    assert 'client-1' not in e.trade_metadata


@pytest.mark.asyncio
async def test_fill_buffered_before_terminal_link_is_applied_first():
    e, monitor, metadata = await _executor()
    e.order_metadata_by_order_id.clear()
    metadata['order_id'] = None
    await e.handle_fill_update(_fill(metadata))
    assert e.unmatched_fills_by_order_id
    await _terminal(e, fill_count_fp='5.00')
    assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5
    assert metadata['terminal_reconciled']
    assert not e.unmatched_fills_by_order_id


@pytest.mark.parametrize('count', [None, 'garbage', 'NaN', '-1', '0.005'])
@pytest.mark.asyncio
async def test_missing_or_invalid_terminal_count_never_means_no_fills(count):
    e, monitor, metadata = await _executor()
    await _terminal(e, **({} if count is None else {'fill_count_fp': count}))
    await e._drop_order_state('client-1')
    e._remove_order_metadata('client-1')
    assert 'client-1' in e.trade_metadata
    assert e.position_manager._total_exposure_unlocked() == 5.0
    await e.handle_fill_update(_fill(metadata))
    assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5
    assert not metadata.get('terminal_reconciled')
    await _terminal(e, fill_count_fp='5.00')
    assert metadata['terminal_reconciled']
    assert await e.position_manager.get_pending_orders() == []


@pytest.mark.asyncio
async def test_explicit_zero_terminal_count_can_release_and_remove_metadata():
    e, monitor, metadata = await _executor()
    await _terminal(e, fill_count_fp='0.00')
    assert 'client-1' not in e.trade_metadata
    assert await e.position_manager.get_pending_orders() == []
    assert not e.order_metadata_by_order_id


@pytest.mark.asyncio
async def test_missing_count_reconciles_from_order_and_fill_reads():
    e, monitor, metadata = await _executor()
    fill = _fill(metadata)
    e.kalshi_client.get_order = AsyncMock(return_value={
        'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '5.00',
    })
    e.kalshi_client.get_fills = AsyncMock(return_value={'fills': [fill]})
    await _terminal(e)
    assert metadata['terminal_reconciled']
    assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5
    await e.handle_fill_update(fill)
    assert len(e.position_manager.trades) == 1


@pytest.mark.asyncio
async def test_failed_read_keeps_risk_until_later_reconciliation():
    e, monitor, metadata = await _executor()
    e.kalshi_client.get_order = AsyncMock(side_effect=OSError('offline'))
    await _terminal(e)
    assert not metadata.get('terminal_reconciled')
    assert e.position_manager._total_exposure_unlocked() == 5.0
    e.kalshi_client.get_order = AsyncMock(return_value={
        'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '0.00',
    })
    await e._reconcile_terminal_order('client-1')
    assert 'client-1' not in e.trade_metadata


@pytest.mark.asyncio
async def test_successful_cancel_request_does_not_erase_inflight_fills():
    e, monitor, metadata = await _executor()
    e.kalshi_client.cancel_order = AsyncMock(return_value={
        'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '5.00',
    })
    await e._cancel_timed_out_order('client-1', metadata)
    assert not metadata.get('terminal_reconciled')
    await e.handle_fill_update(_fill(metadata))
    assert metadata['terminal_reconciled']
    assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5


@pytest.mark.asyncio
async def test_terminal_cleanup_waits_for_fill_transaction():
    e, monitor, metadata = await _executor()
    entered, resume = asyncio.Event(), asyncio.Event()
    add_position = e.position_manager.add_position

    async def delayed_add(**kwargs):
        entered.set()
        await resume.wait()
        await add_position(**kwargs)

    e.position_manager.add_position = delayed_add
    task = asyncio.create_task(e.handle_fill_update(_fill(metadata)))
    await entered.wait()
    await _terminal(e, fill_count_fp='5.00')
    assert await e.position_manager.get_all_positions() == []
    assert e.position_manager._total_exposure_unlocked() == 5.0
    assert not metadata.get('terminal_reconciled')
    resume.set()
    await task
    await asyncio.sleep(0)
    assert metadata['terminal_reconciled']
    assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5


@pytest.mark.asyncio
async def test_restored_order_count_excludes_historical_fills_already_in_snapshot():
    e, monitor, metadata = await _executor()
    metadata.update(reconciled_from_exchange=True, reconciled_fill_count=4)
    await _terminal(e, fill_count_fp='9.00')
    assert metadata['terminal_fill_count'] == 5
    await e.handle_fill_update(_fill(metadata))
    assert metadata['terminal_reconciled']


@pytest.mark.asyncio
async def test_metadata_capacity_does_not_evict_unreconciled_intent():
    e, monitor, metadata = await _executor()
    await _terminal(e)
    e._trade_metadata_max_size = 1
    with pytest.raises(RuntimeError, match='refusing to evict'):
        e._store_order_metadata('new', {'client_order_id': 'new'})
    assert e.order_metadata_by_order_id['exchange-1'] is metadata
    assert e.trade_metadata == {'client-1': metadata}


@pytest.mark.asyncio
async def test_failed_fill_replay_resumes_and_then_finalizes_terminal_order():
    e, monitor, metadata = await _executor()
    await _terminal(e, fill_count_fp='5.00')
    e.position_manager.add_position = AsyncMock(side_effect=RuntimeError('interrupted'))
    fill = _fill(metadata)
    with pytest.raises(RuntimeError, match='interrupted'):
        await e.handle_fill_update(fill)
    assert metadata['applied_fill_size'] == 0
    assert not metadata.get('terminal_reconciled')
    assert 'fill-1' not in e.processed_fill_ids

    e.position_manager.add_position = PositionManager.add_position.__get__(
        e.position_manager,
        PositionManager,
    )
    await e.handle_fill_update(fill)
    metadata = e.trade_metadata['client-1']
    assert metadata['applied_fill_size'] == 5
    assert metadata['terminal_reconciled']
    assert 'fill-1' in e.processed_fill_ids
    assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5


@pytest.mark.asyncio
async def test_ioc_http_terminal_response_retains_delayed_fill_metadata():
    e, monitor, metadata = await _executor()
    # This fixture normally represents an accepted order; this test starts
    # immediately before its initial HTTP submission.
    metadata.pop("order_id")
    e.order_metadata_by_order_id.clear()
    e.submissions_enabled = True
    e.use_batch = False
    e.kalshi_client.create_order = AsyncMock(return_value={'order': {
        'order_id': 'exchange-1', 'status': 'canceled', 'fill_count_fp': '5.00',
    }})
    await e._process_order({**metadata, 'size': 10})
    await asyncio.sleep(0)
    assert metadata['terminal_status'] == 'canceled'
    assert not metadata.get('terminal_reconciled')
    await e.handle_fill_update(_fill(metadata))
    assert (await e.position_manager.get_position('TEST', 'yes'))['size'] == 5
    assert metadata['terminal_reconciled']


@pytest.mark.asyncio
async def test_expired_terminal_client_id_cannot_be_reused():
    e, monitor, metadata = await _executor()
    await _terminal(e)
    e.pending_client_order_ids['client-1'] = (time.time() - 120, 0)
    assert await e.execute_trade(
        ticker='TEST', side='yes', action='buy', price=50, size=10,
            edge=.2, sizing_edge=.2, pinnacle_price=.65, kalshi_price=.5,
            client_order_id='client-1',
    ) is None
    assert e.trade_metadata['client-1'] is metadata
    assert e.position_manager._total_exposure_unlocked() == 5.0


@pytest.mark.asyncio
async def test_capacity_rejection_rolls_back_only_new_reservation():
    e, monitor, metadata = await _executor()
    await _terminal(e)
    e._trade_metadata_max_size = 1
    e.max_concurrent_orders = 10
    e.submissions_enabled = True
    assert await e.execute_trade(
        ticker='OTHER', side='yes', action='buy', price=50, size=10,
            edge=.2, sizing_edge=.2, pinnacle_price=.65, kalshi_price=.5,
            client_order_id='new',
    ) is None
    assert set(e.pending_client_order_ids) == {'client-1'}
    assert e.trade_metadata == {'client-1': metadata}
    assert e.position_manager._total_exposure_unlocked() == 5.0
