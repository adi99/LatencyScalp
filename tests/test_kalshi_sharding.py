"""Offline shard routing, cash isolation and recovery regressions."""
import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.kalshi.sharding import shard_cash
from src.strategy.position_manager import PositionManager
from src.utils.retry import RateLimiter, WritePriority
from tests.factories import make_kalshi_client, make_executor


def response(payload):
    return SimpleNamespace(to_dict=lambda: payload)


@pytest.mark.asyncio
async def test_create_cancel_and_restart_route_to_market_shard():
    client = make_kalshi_client()
    client.remember_market_shard({'ticker': 'GAME', 'exchange_index': 3})
    sdk = SimpleNamespace(
        create_order_v2=AsyncMock(return_value=response({'order_id': 'o1'})),
        cancel_order_v2=AsyncMock(return_value=response({'order_id': 'o1'})),
    )
    client.client = sdk
    await client.create_order('GAME', 'yes', 'buy', 1, yes_price=50)
    assert sdk.create_order_v2.call_args.kwargs['exchange_index'] == 3
    await client.cancel_order('o1')
    assert sdk.cancel_order_v2.call_args.kwargs['exchange_index'] == 3
    assert client.rate_limiter.get_stats()['write_total_tokens_spent'] == 0
    assert client.rate_limiter.get_stats()['shard_writes'][3]['write_total_tokens_spent'] == 12

    recovered = make_kalshi_client()
    recovered.client = sdk
    recovered.restore_order_route({'order_id': 'o1', 'ticker': 'GAME', 'exchange_index': 3})
    await recovered.cancel_order('o1')
    assert sdk.cancel_order_v2.call_args.kwargs['exchange_index'] == 3


@pytest.mark.asyncio
@pytest.mark.parametrize('index', [None, -1, True, '3'])
async def test_missing_or_malformed_shard_never_submits(index):
    client = make_kalshi_client()
    client.get_market = AsyncMock(return_value={'ticker': 'GAME', 'exchange_index': index})
    client.client = SimpleNamespace(create_order_v2=AsyncMock())
    result = await client.create_order('GAME', 'yes', 'buy', 1, yes_price=50)
    assert result['not_submitted']
    client.client.create_order_v2.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancel_unknown_order_reads_authoritative_route():
    client = make_kalshi_client()
    client.client = SimpleNamespace(
        get_order=AsyncMock(return_value=response({'order': {
            'order_id': 'o1', 'ticker': 'GAME', 'exchange_index': 3}})),
        cancel_order_v2=AsyncMock(return_value=response({'order_id': 'o1'})),
    )
    await client.cancel_order('o1')
    client.client.get_order.assert_awaited_once_with('o1')
    assert client.client.cancel_order_v2.call_args.kwargs['exchange_index'] == 3


@pytest.mark.asyncio
async def test_group_mismatch_blocks_and_trigger_uses_group_shard():
    client = make_kalshi_client(subaccount=1, order_group_id='group3')
    client.remember_market_shard({'ticker': 'GAME', 'exchange_index': 0})
    client.client = SimpleNamespace(
        get_order_group=AsyncMock(return_value=response({
            'exchange_index': 3, 'is_auto_cancel_enabled': True})),
        trigger_order_group=AsyncMock(), create_order_v2=AsyncMock(),
    )
    result = await client.create_order('GAME', 'yes', 'buy', 1, yes_price=50)
    assert result['not_submitted']
    client.client.create_order_v2.assert_not_awaited()
    await client.trigger_order_group()
    assert client.client.trigger_order_group.call_args.kwargs['exchange_index'] == 3
    client.client.create_order_v2.return_value = response({'order_id': 'exit'})
    await client.create_order('GAME', 'yes', 'sell', 1, yes_price=50,
                              time_in_force='immediate_or_cancel')
    assert not client.client.create_order_v2.call_args.kwargs.get('order_group_id')
    assert client.client.create_order_v2.call_args.kwargs['exchange_index'] == 0


def test_breakdown_is_dollars_and_rejects_duplicate_and_nonfinite():
    assert shard_cash({'balance_breakdown': [{'exchange_index': 3, 'balance': '12.34'}]}) == {3: 12.34}
    for rows in ([{'exchange_index': 3, 'balance': 'NaN'}],
                 [{'exchange_index': 3, 'balance': '1'}] * 2):
        with pytest.raises(ValueError):
            shard_cash({'balance_breakdown': rows})


@pytest.mark.asyncio
async def test_restricted_key_balance_queries_known_shards():
    client = make_kalshi_client(subaccount=1, order_group_id='group3')
    client.remember_market_shard({'ticker': 'GAME', 'exchange_index': 3})
    client.client = SimpleNamespace(get_balance=AsyncMock(side_effect=[
        response({'balance': 10000, 'portfolio_value': 0}),
        response({'balance': 1234, 'portfolio_value': 0}),
    ]))
    balance = await client.get_balance()
    assert balance['shard_cash_dollars'] == {3: 12.34}
    assert client.client.get_balance.call_args.kwargs == {'subaccount': 1, 'exchange_index': 3}


@pytest.mark.asyncio
async def test_reservations_isolate_shards_and_restore_identity():
    pm = PositionManager(10000, 10000)
    pm.register_market_shard('A', 3)
    pm.register_market_shard('B', 3)
    pm.register_market_shard('C', 0)
    pm.set_venue_cash({'kalshi': 1000})
    pm.set_shard_cash({3: 1, 0: 999})
    async def reserve(cid, ticker):
        return await pm.reserve_pending_order(client_order_id=cid, ticker=ticker, side='yes', action='buy', size=10, price=50, edge=.2,
                                             risk_context={'estimated_fee_per_contract': .02})
    assert await reserve('a', 'A') == 1
    assert await pm.shard_reservations_funded('A')
    cash = await pm.cash_evidence()
    assert cash['kalshi']['available'] == pytest.approx(999.48)
    assert cash['kalshi:3']['available'] == pytest.approx(.48)
    assert await reserve('b', 'B') == 0
    assert await reserve('c', 'C') == 10
    state = await pm.export_reservation('a')
    assert state['exchange_index'] == 3
    other = PositionManager(10000, 10000)
    await other.replace_pending_orders([state])
    assert other.market_shards['A'] == 3
    pm._record_venue_cash_flow_unlocked('A', Decimal('-.52'))
    await pm.release_pending_order('a')
    assert await reserve('b', 'B') == 0
    pm.set_shard_cash({0: 999})
    assert pm._venue_cash_available_unlocked('kalshi:3') == 0
    assert not await pm.shard_reservations_funded('A')


@pytest.mark.asyncio
async def test_shard_budget_does_not_block_independent_market_and_keeps_exit_reserve():
    limiter = RateLimiter(write_limit=100, write_capacity=30, write_reserve_tokens=20)
    await limiter.acquire_write('create_order_v2', exchange_index=3, priority=WritePriority.ENTRY)
    blocked = asyncio.create_task(limiter.acquire_write('create_order_v2', exchange_index=3, priority=WritePriority.ENTRY))
    await asyncio.sleep(0)
    assert not blocked.done()
    await asyncio.wait_for(limiter.acquire_write('create_order_v2', exchange_index=2, priority=WritePriority.ENTRY), .05)
    await asyncio.wait_for(limiter.acquire_write('cancel_order_v2', exchange_index=3, priority=WritePriority.URGENT), .05)
    blocked.cancel()
    await asyncio.gather(blocked, return_exceptions=True)


@pytest.mark.asyncio
async def test_executor_persists_route_with_atomic_reservation():
    client = SimpleNamespace(resolve_exchange_index=AsyncMock(return_value=3), restore_order_route=lambda row: None)
    pm = PositionManager(1000, 1000)
    pm.set_shard_cash({3: 100})
    executor = make_executor(kalshi_client=client, position_manager=pm, submissions_enabled=True)
    cid = await executor.execute_trade('GAME', 'yes', 'buy', 50, 1, .2, 0.6, 0.5, sizing_edge=.2)
    assert cid
    assert executor.trade_metadata[cid]['exchange_index'] == 3
    assert (await pm.export_reservation(cid))['exchange_index'] == 3


@pytest.mark.asyncio
async def test_sql_admission_and_restart_preserve_shard(tmp_path):
    from src.storage.ledger import TransactionalLedger
    from tests.storage.ledger_helpers import admission
    ledger = TransactionalLedger(f"sqlite+aiosqlite:///{(tmp_path / 'shards.db').as_posix()}")
    await ledger.initialize()
    order, reservation = admission()
    order['exchange_index'] = reservation['exchange_index'] = 3
    await ledger.admit_order(order, reservation)
    state = await ledger.load_runtime_state()
    assert state['orders'][0]['exchange_index'] == 3
    assert state['reservations'][0]['exchange_index'] == 3
    pm = PositionManager(1000, 1000)
    await pm.replace_pending_orders(state['reservations'])
    assert pm.market_shards[order['ticker']] == 3
    await ledger.close()


@pytest.mark.asyncio
async def test_missing_shard_cash_blocks_live_but_not_paper():
    for live in (True, False):
        client = SimpleNamespace(resolve_exchange_index=AsyncMock(return_value=3), restore_order_route=lambda row: None)
        executor = make_executor(kalshi_client=client, submissions_enabled=live)
        result = await executor.execute_trade('GAME', 'yes', 'buy', 50, 1, .2, sizing_edge=.2)
        assert bool(result) is (not live)


@pytest.mark.asyncio
async def test_cash_refresh_prevents_submission_of_unfunded_reserved_entry():
    client = SimpleNamespace(resolve_exchange_index=AsyncMock(return_value=3), restore_order_route=lambda row: None)
    pm = PositionManager(1000, 1000)
    pm.set_shard_cash({3: 100})
    executor = make_executor(kalshi_client=client, position_manager=pm, submissions_enabled=True)
    cid = await executor.execute_trade('GAME', 'yes', 'buy', 50, 1, .2, sizing_edge=.2)
    assert cid
    request = executor.order_queue.get_nowait()
    pm.set_shard_cash({3: 0, 0: 1000})
    assert await executor._entry_submission_reason(request) == 'exchange_shard_unfunded'


@pytest.mark.asyncio
async def test_cash_refresh_rechecks_fixed_percentage_even_when_shard_can_fund_order():
    client = SimpleNamespace(resolve_exchange_index=AsyncMock(return_value=3), restore_order_route=lambda row: None)
    pm = PositionManager(1000, 1000, fixed_entry_cash_fraction=.10)
    pm.set_venue_cash({'kalshi': 100})
    pm.set_shard_cash({3: 100})
    executor = make_executor(kalshi_client=client, position_manager=pm, submissions_enabled=True)
    cid = await executor.execute_trade('GAME', 'yes', 'buy', 50, 19, .2, sizing_edge=.2)
    assert cid
    request = executor.order_queue.get_nowait()
    assert await executor._entry_submission_reason(request, submitting=False) is None
    pm.set_venue_cash({'kalshi': 50})
    pm.set_shard_cash({3: 50})
    assert await pm.shard_reservations_funded('GAME')
    assert await executor._entry_submission_reason(request) == 'entry_cash_budget_exceeded'
