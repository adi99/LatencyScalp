"""Pending buys reserve the same rolling capacity as committed fills."""
import asyncio
from decimal import Decimal

import pytest

from src.strategy.hard_risk import HardRiskController, HardRiskLimits
from tests.test_unsent_order_cleanup import _executor
from tests.test_terminal_order_reconciliation import _fill


async def make_executor(limit=250):
    e = await _executor()
    e.hard_risk = HardRiskController(HardRiskLimits(Decimal('1000'), 10, limit, Decimal('5000')))
    return e


async def buy(e, key, size=100):
    return await e.execute_trade(ticker=key, side='yes', action='buy', price=50,
                                 size=size, edge=.5, sizing_edge=.5, client_order_id=key)


@pytest.mark.asyncio
async def test_concurrent_orders_cannot_overreserve_minute_capacity():
    e = await make_executor()
    try:
        results = await asyncio.gather(*(buy(e, f'ORDER-{i}') for i in range(3)))
        assert sum(result is not None for result in results) == 2
        assert sum(row['size'] for row in await e.position_manager.get_pending_orders()) == 200
    finally:
        await e.ledger.close()


@pytest.mark.asyncio
async def test_partial_fill_transfers_capacity_and_terminal_releases_only_remainder():
    e = await make_executor(100)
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
async def test_admission_waits_for_fill_transfer_or_rollback(fail_commit):
    e = await make_executor(100)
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
async def test_submission_rechecks_activity_without_double_counting_own_reservation():
    e = await make_executor(100)
    try:
        await buy(e, 'TEST', 100)
        request = e.order_queue.get_nowait()
        assert await e._validate_entry_submission(request) is None
        e.hard_risk.record_fill('external-exit', 1, Decimal('50'))
        assert await e._validate_entry_submission(request) == 'max_contracts_per_minute'
    finally:
        await e.ledger.close()


@pytest.mark.asyncio
async def test_restored_pending_orders_keep_capacity_until_confirmed_release(monkeypatch):
    e = await make_executor(100)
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
